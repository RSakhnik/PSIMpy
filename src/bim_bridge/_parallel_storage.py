"""Durable files and ownership for a parallel export directory."""

from contextlib import closing
import errno
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile

from ._files import _atomic_json, _file_sha256
from .errors import BimBridgeError
from .exports import ExportArtifact
from .types import element_payload, guid, utc


def _digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def _local_valid(path, metadata):
    if not metadata or not path.is_file() or path.stat().st_size != metadata.get('TotalLength'):
        return False
    return _file_sha256(path) == str(metadata.get('Sha256', '')).lower()


class _SessionLock:
    @staticmethod
    def _acquire(stream):
        stream.seek(0)
        if os.name == 'nt':
            import msvcrt
            msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)

    @staticmethod
    def _open(path):
        stream = path.open('a+b')
        if stream.seek(0, 2) == 0:
            stream.write(b'0'); stream.flush()
        return stream

    def __init__(self, directory):
        self.local_fallback = False
        self.stream = self._open(directory / '.session.lock')
        try:
            self._acquire(self.stream)
        except OSError as error:
            self.stream.close()
            unsupported = {errno.ENOSYS, getattr(errno, 'ENOTSUP', -1), getattr(errno, 'EOPNOTSUPP', -2)}
            if error.errno not in unsupported:
                raise BimBridgeError('EXPORT_IN_USE', 'Этот parallel export уже выполняется') from error
            # FUSE/mounted storage may not implement advisory locks. Durable data
            # stays on the selected filesystem; only the OS owner lock is local.
            user = str(os.getuid()) if hasattr(os, 'getuid') else 'user'
            root = Path(tempfile.gettempdir()) / ('psimpy-owner-locks-'+user)
            root.mkdir(mode=0o700, parents=True, exist_ok=True)
            key = hashlib.sha256(os.path.normcase(str(directory)).encode()).hexdigest()
            self.stream = self._open(root / (key+'.lock'))
            try:
                self._acquire(self.stream)
            except OSError as fallback_error:
                self.stream.close()
                code = 'LOCK_UNAVAILABLE' if fallback_error.errno in unsupported else 'EXPORT_IN_USE'
                raise BimBridgeError(code, 'Не удалось получить локальный owner lock export') from fallback_error
            self.local_fallback = True

    def close(self):
        self.stream.close()


class ParallelExportStorage:
    def __init__(self, directory):
        self.directory = directory
        self.directory.mkdir(parents=True, exist_ok=True)
        self.owner = _SessionLock(directory)
        self.manifest_path = directory / 'manifest.json'
        self._generation_path = directory / '.session-owner.json'
        self._released_manifest = None

    @property
    def lock_scope(self):
        return "host-local-fallback" if self.owner.local_fallback else "filesystem"

    def has_manifest(self):
        return self.manifest_path.exists()

    def read_manifest(self):
        return json.loads(self.manifest_path.read_text(encoding='utf-8'))

    def save_manifest(self, manifest):
        _atomic_json(self.manifest_path, manifest)

    def save_summary(self, summary):
        _atomic_json(self.directory / 'summary.json', summary)

    def claim(self, generation):
        _atomic_json(self._generation_path, generation)

    def reacquire(self, generation):
        reopening = self.owner.stream.closed
        if reopening:
            self.owner = _SessionLock(self.directory)
        try:
            if reopening and (self._released_manifest is None
                              or _file_sha256(self.manifest_path) != self._released_manifest):
                raise BimBridgeError('EXPORT_CONFLICT', 'Сохранённый manifest export изменился')
            saved = json.loads(self._generation_path.read_text(encoding='utf-8'))
        except (OSError, ValueError) as error:
            raise BimBridgeError('EXPORT_CONFLICT', 'Владелец каталога export изменился') from error
        if saved != generation:
            raise BimBridgeError('EXPORT_CONFLICT', 'Владелец каталога export изменился')

    def release(self):
        """Remember the durable manifest while still holding the writer lock."""
        try:
            self._released_manifest = _file_sha256(self.manifest_path)
        except OSError:
            # Without a readable snapshot a later reacquire must fail closed.
            self._released_manifest = None
        finally:
            self.close()

    def close(self):
        self.owner.close()

    def validate_manifest(self, manifest, *, states, max_source_elements):
        try:
            m = manifest; shards = m['Shards']
            if not isinstance(shards, list) or m['ShardCount'] != len(shards) or not utc(m['ModelVersionUtc']):
                raise ValueError('invalid session shape')
            count = 0
            for number, shard in enumerate(shards):
                if (shard['ShardId'] != number or shard['State'] not in states
                        or type(shard['ElementCount']) is not int or not 1 <= shard['ElementCount'] <= m['ShardSize']
                        or type(shard['RetryCount']) is not int or shard['RetryCount'] < 0):
                    raise ValueError('invalid shard shape')
                guid(shard['ClientRequestId']); self.path(shard['Destination']); self.path(shard['Selection'])
                if shard.get('TaskId'):
                    guid(shard['TaskId'])
                elif shard['State'] not in {'PENDING', 'SUBMITTED', 'FAILED'}:
                    raise ValueError('missing task identity')
                count += shard['ElementCount']
            if count > max_source_elements:
                raise BimBridgeError('RESOURCE_LIMIT', 'max_source_elements exceeded')
        except (KeyError, TypeError, ValueError) as error:
            raise BimBridgeError('INTEGRITY_ERROR', 'Повреждён session manifest') from error

    def path(self, relative):
        path = (self.directory / relative).resolve()
        if self.directory not in path.parents:
            raise BimBridgeError('INTEGRITY_ERROR', 'Путь shard выходит за каталог export')
        return path

    def _batches(self, elements, shard_size, max_source_elements):
        # Deterministic first-occurrence order with bounded-memory cross-shard
        # deduplication. Selection scratch is capped at 1 GiB, never geometry.
        with tempfile.TemporaryDirectory(prefix='psimpy-selection-') as directory:
            with closing(sqlite3.connect(str(Path(directory)/'selection.sqlite'))) as index:
                index.execute('PRAGMA page_size=4096')
                index.execute('PRAGMA journal_mode=OFF')
                index.execute('PRAGMA synchronous=OFF')
                index.execute('PRAGMA cache_size=-2048')
                index.execute('PRAGMA max_page_count=262144')
                index.execute('CREATE TABLE ids(part TEXT,element TEXT,PRIMARY KEY(part,element)) WITHOUT ROWID')
                batch = []; count = 0
                for element in elements:
                    value = element_payload(element)
                    try:
                        added = index.execute('INSERT OR IGNORE INTO ids VALUES(?,?)',
                                              (value['ModelPartId'], value['ElementId'])).rowcount
                    except sqlite3.OperationalError as error:
                        raise BimBridgeError('RESOURCE_LIMIT', 'Selection scratch quota exceeded') from error
                    if not added:
                        continue
                    count += 1
                    if count > max_source_elements:
                        raise BimBridgeError('RESOURCE_LIMIT', 'max_source_elements exceeded')
                    batch.append(value)
                    if len(batch) == shard_size:
                        yield batch; batch = []
                if batch:
                    yield batch

    def write_selections(self, elements, shard_size, max_source_elements):
        selections = self.directory / 'selections'; selections.mkdir(exist_ok=True)
        for number, batch in enumerate(self._batches(elements, shard_size, max_source_elements)):
            name = f'selections/shard-{number:06d}.json'
            if self.path(f'shard-{number:06d}.bbsp').exists():
                raise FileExistsError('Каталог содержит artifact без session manifest')
            if self.path(name).exists():
                previous = json.loads(self.path(name).read_text(encoding='utf-8'))
                if _digest(previous) != _digest(batch):
                    raise BimBridgeError('EXPORT_CONFLICT', 'Изменилась ранее сохранённая selection')
            else:
                _atomic_json(self.path(name), batch)
            yield dict(ShardId=number, Selection=name, ElementIdentity=_digest(batch),
                       ElementCount=len(batch), Destination=f'shard-{number:06d}.bbsp')

    def check_elements(self, elements, shards, shard_size, max_source_elements):
        count = 0
        for count, batch in enumerate(self._batches(elements, shard_size, max_source_elements), 1):
            if count > len(shards) or _digest(batch) != shards[count-1]['ElementIdentity']:
                raise BimBridgeError('EXPORT_CONFLICT', 'Изменился набор исходных элементов')
        if count != len(shards):
            raise BimBridgeError('EXPORT_CONFLICT', 'Изменилось число shards')

    def read_selection(self, name, identity):
        elements = json.loads(self.path(name).read_text(encoding='utf-8'))
        if _digest(elements) != identity:
            raise BimBridgeError('INTEGRITY_ERROR', 'Повреждён набор элементов shard')
        return elements

    def reusable_artifact(self, path, metadata):
        return _local_valid(path, metadata)

    def untracked_artifact_bytes(self, reserved_names):
        total = 0
        for path in self.directory.glob('shard-*'):
            name = path.name.removesuffix('.inprogress')
            if name.endswith('.bbsp') and name not in reserved_names:
                try:
                    total += path.stat().st_size
                except FileNotFoundError:
                    pass
        return total

    def validate_artifact(self, path, metadata, model_version):
        result = ExportArtifact(path, metadata['TaskId'], metadata).spatial().validate()
        if utc(result['Manifest'].get('ModelVersionUtc')) != model_version:
            raise BimBridgeError('MODEL_CHANGED', 'Snapshot shard не совпал с export session')
        return result

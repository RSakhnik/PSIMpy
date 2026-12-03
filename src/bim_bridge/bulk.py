"""Последовательные выгрузки без скрытого усечения и локальные checkpoints."""
import collections
import hashlib
import itertools
import json
import os
from pathlib import Path
import re
import tempfile
import uuid
from ._transport_identity import checkpoint_identity
from .errors import BimBridgeError, IncompleteResult
from .types import Condition, guid, element_payload, utc
from ._batch_request import ExportSnapshot, _checked, _export_snapshot, _run
from ._files import _atomic_json, publish
from ._paging import iter_search_pages
from ._spatial_contract import _complete

def _batch_complete(operation, payload, result):
    """Whether a result may be reused as a complete batch response."""
    if operation not in ('load-element-properties', 'get-element-relations'):
        return True
    if not isinstance(result, dict) or result.get('Truncated') or any(
            result.get(name) for name in ('FailedElementIds', 'ElementErrors', 'Warnings')):
        return False
    rows = result.get('Elements')
    if not isinstance(rows, list):
        return False
    try:
        requested = [(guid(e['ModelPartId']), guid(e['ElementId'])) for e in payload['ElementIds']]
        actual = [(guid(e['Element']['ModelPartId']), guid(e['Element']['ElementId']))
                  if operation == 'get-element-relations' else
                  (guid(e['ModelPartId']), guid(e['ElementId'])) for e in rows]
    except (KeyError, TypeError, ValueError):
        return False
    if len(requested) != len(set(requested)) or len(actual) != len(set(actual)) or set(actual) != set(requested):
        return False
    if operation == 'get-element-relations' and any(e.get('ChildrenTruncated') for e in rows):
        return False
    expected_version = payload.get('ModelVersionUtc')
    if expected_version is None:
        return True
    try:
        return utc(result.get('ModelVersionUtc')) == utc(expected_version)
    except (ValueError, OverflowError):
        return False

class Checkpoints:
    """Одна папка — один снимок выгрузки. Для свежих данных создайте новую папку."""
    def __init__(self, client, directory):
        self.client = client
        # Не смешиваем результаты разных серверов/токенов. Сам токен не сохраняется.
        identity = checkpoint_identity(client._http)
        self.directory = Path(directory) / identity
        self.directory.mkdir(parents=True, exist_ok=True)

    def run(self, operation, payload, **options):
        wait_options = {k: options.pop(k) for k in ("timeout", "on_status", "cancel_on_timeout") if k in options}
        key = hashlib.sha256(json.dumps([operation, payload, options], sort_keys=True, ensure_ascii=False, default=str).encode()).hexdigest()
        result_path = self.directory / (key + '.result.json')
        checksum_path = self.directory / (key + '.sha256.json')
        state_path = self.directory / (key + '.task.json')
        spatial = operation == 'get-element-spatial-data'
        unpinned_read = operation in ('search-elements', 'load-element-properties', 'get-element-relations', 'get-element-spatial-data') and not payload.get('ModelVersionUtc')
        refresh_completed = result_path.exists() and unpinned_read
        if result_path.exists() and not unpinned_read:
            cache_valid = True
            if checksum_path.exists():
                try:
                    expected = json.loads(checksum_path.read_text(encoding='utf-8'))['Sha256']
                    cache_valid = hashlib.sha256(result_path.read_bytes()).hexdigest() == expected
                except (KeyError, ValueError, OSError):
                    cache_valid = False
            elif operation in ('load-element-properties', 'get-element-relations',
                               'get-element-spatial-data'):
                cache_valid = False
            try:
                result = json.loads(result_path.read_text(encoding="utf-8")) if cache_valid else None
            except (ValueError, OSError):
                if not spatial and operation not in ('load-element-properties', 'get-element-relations'):
                    raise
                result = None
            if spatial:
                if result is not None and not _complete(result, payload['ElementIds']):
                    refresh_completed = True
                usable = result is not None and not refresh_completed
            else:
                usable = result is not None and _batch_complete(operation, payload, result)
            if usable:
                if payload.get('ModelVersionUtc'):
                    ExportSnapshot(payload['ModelVersionUtc']).accept(result)
                return result
        state = json.loads(state_path.read_text()) if state_path.exists() and not refresh_completed else {"request_id": str(uuid.uuid4())}
        if spatial and state.get('spatial_incomplete'):
            state = {"request_id": str(uuid.uuid4())}
        if state.get('batch_incomplete'):
            if state.get('incomplete_attempts', 0) >= 3:
                raise IncompleteResult('Repeated incomplete batch responses; start a new checkpoint session', state)
            state = {'request_id': str(uuid.uuid4()),
                     'incomplete_attempts': state.get('incomplete_attempts', 0)}
        def mark_incomplete():
            state['batch_incomplete'] = True
            state['incomplete_attempts'] = state.get('incomplete_attempts', 0) + 1
            _atomic_json(state_path, state)
        for attempt in range(2):
            _atomic_json(state_path, state)
            if not state.get("task_id"):
                task = self.client.submit(operation, payload, client_request_id=state['request_id'], **options)
                state['task_id'] = task.id
                _atomic_json(state_path, state)
            task = self.client.task(state['task_id'])
            try:
                task.wait(**wait_options)
                result = task.result()
            except BimBridgeError as exc:
                if attempt == 0 and (exc.status_code in (404, 410) or exc.code in ("RESULT_EXPIRED", "EXPIRED")):
                    state = {"request_id": str(uuid.uuid4())}
                    continue
                raise
            if payload.get('ModelVersionUtc'):
                try:
                    ExportSnapshot(payload['ModelVersionUtc']).accept(result)
                except IncompleteResult:
                    if operation in ('load-element-properties', 'get-element-relations'):
                        mark_incomplete()
                    raise
            if spatial:
                if not _complete(result, payload['ElementIds']):
                    state['spatial_incomplete'] = True
                    _atomic_json(state_path, state)
                    return result
            if _batch_complete(operation, payload, result):
                _atomic_json(result_path, result)
                _atomic_json(checksum_path, {'Sha256': hashlib.sha256(result_path.read_bytes()).hexdigest()})
            elif operation in ('load-element-properties', 'get-element-relations'):
                mark_incomplete()
            return result

def select_parts(context, *, project=None, name_contains=None, model_key=None, allow_partial=False):
    if not allow_partial and context.get("CatalogState") != "complete":
        raise IncompleteResult("Каталог неполный. Обновите его или явно задайте allow_partial=True", context)
    found, seen = [], set()
    for model in context.get("Models", []):
        if project and model.get("ProjectName", "").casefold() != project.casefold():
            continue
        if model_key and model.get("ModelKey", "").lower() != guid(model_key):
            continue
        for part in model.get("ModelParts", []):
            if name_contains and name_contains.casefold() not in part.get("DisplayName", "").casefold():
                continue
            key = (model['ModelKey'], part['ModelPartId'])
            if key not in seen:
                found.append(dict(part, ModelKey=model['ModelKey'], ProjectName=model.get('ProjectName'),
                                  CatalogState=context.get('CatalogState')))
                seen.add(key)
    return found

def _strict_batch(operation, payload, result):
    if not _batch_complete(operation, payload, result):
        raise IncompleteResult('Пакет неполный, содержит повторяющиеся или посторонние ID', result)
    return result

def _ifc_id(value):
    alphabet = '0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz_$'
    number, output = uuid.UUID(value).int, ''
    for _ in range(22):
        output = alphabet[number & 63] + output
        number >>= 6
    return output

def iter_search_elements(client, model_key, part_ids, *, conditions=(), max_results=10000,
                         checkpoints=None, max_queries=10000, snapshot=None, model_version_utc=None, **options):
    """Все найденные элементы по явно заданным частям. Фильтры соединяются AND.

    Если индекс не позволяет безопасно разделить выборку, возбуждается
    IncompleteResult. Ограничения воркера не отключаются.
    """
    supports=getattr(client,'supports',None)
    if supports is not None and supports('paged-search-v2',model_key=model_key):
        for page in iter_search_pages(client,model_key,part_ids,conditions=conditions,page_size=max_results,
                max_pages=max_queries,checkpoints=checkpoints,snapshot=snapshot,model_version_utc=model_version_utc,**options):
            for element in page['Elements']:
                yield dict(element,ModelVersionUtc=page['ModelVersionUtc'],SnapshotVerified=True)
        return
    model_key = guid(model_key)
    if max_results <= 0 or max_queries <= 0:
        raise ValueError("Лимиты должны быть положительными")
    base = [c.payload() if isinstance(c, Condition) else c for c in conditions]
    queries = 0
    snapshot = _export_snapshot(snapshot, model_version_utc)
    def query(part, filters):
        nonlocal queries
        queries += 1
        if queries > max_queries:
            raise IncompleteResult("Достигнут лимит max_queries, выгрузка не завершена")
        result = snapshot.accept(_checked(_run(client, checkpoints, 'search-elements',
            snapshot.payload({'TargetModelKey': model_key, 'TargetModelPartIds': [part], 'LogicalOperator': 'And',
             'Conditions': filters, 'MaxResults': max_results}), model_key, options)))
        for element in result['Elements']:
            if element['ModelPartId'].lower() != part:
                raise IncompleteResult("Поиск вернул элемент чужой части", result)
        return result
    def split(part, filters, depth=0):
        result = query(part, filters)
        values = [_ifc_id(e['ElementId']) for e in result['Elements']]
        # Проверяем соответствие GUID и GlobalId также на конечных диапазонах.
        for f in filters[len(base):]:
            if f['Operator'] == 'Regexp' and any(not re.search(f['Value'], v) for v in values):
                raise IncompleteResult("GlobalId индекса не соответствует ElementId. Нужно другое условие поиска", result)
        if not result.get('Truncated'):
            yield from result['Elements']
            return
        if depth >= 64 or not result['Elements']:
            raise IncompleteResult("Не удалось разделить усечённый результат", result)
        candidates = []
        for pos in range(22):
            counts = collections.Counter(v[pos] for v in values)
            chars, total = sorted(counts), 0
            for n, ch in enumerate(chars[:-1]):
                total += counts[ch]
                candidates.append((abs(len(values)-2*total), pos, ''.join(chars[:n+1])))
        if not candidates:
            raise IncompleteResult("Нельзя разделить повторяющийся GlobalId", result)
        _, pos, chars = min(candidates)
        for negate in ('', '^'):
            regex = '^.{' + str(pos) + '}[' + negate + re.escape(chars) + '].*$'
            yield from split(part, filters + [Condition('GlobalId', 'Regexp', regex, 'Common_Properties').payload()], depth+1)
    for part in dict.fromkeys(guid(p) for p in part_ids):
        seen = set()
        for element in split(part, base + [Condition('GlobalId', category='Common_Properties').payload()]):
            if element['ElementId'] in seen:
                raise IncompleteResult("Поисковые диапазоны пересеклись")
            seen.add(element['ElementId'])
            yield dict(element, ModelVersionUtc=snapshot.version, SnapshotVerified=snapshot.verified)
        missing = query(part, base + [Condition('GlobalId', 'NotDefined', category='Common_Properties').payload()])
        if missing.get('Truncated'):
            raise IncompleteResult("Слишком много элементов без GlobalId. Нужен более узкий фильтр", missing)
        for element in missing['Elements']:
            if element['ElementId'] in seen:
                raise IncompleteResult("Defined и NotDefined вернули один элемент", missing)
            seen.add(element['ElementId'])
            yield dict(element, ModelVersionUtc=snapshot.version, SnapshotVerified=snapshot.verified)

def _batches(elements, size):
    if size <= 0:
        raise ValueError("Размер пакета должен быть положительным")
    iterator = iter(elements)
    while batch := list(itertools.islice(iterator, size)):
        versions = {utc(e['ModelVersionUtc']) for e in batch if isinstance(e, dict) and e.get('ModelVersionUtc')}
        if len(versions) > 1:
            raise BimBridgeError('MODEL_CHANGED', 'Input elements belong to different snapshots', retryable=True)
        yield [dict(element_payload(e), **({'ModelVersionUtc': next(iter(versions))} if versions else {})) for e in batch]

def _batch_snapshot(batch, snapshot):
    versions = {utc(e.pop('ModelVersionUtc')) for e in batch if e.get('ModelVersionUtc')}
    if versions:
        snapshot.accept({'ModelVersionUtc': next(iter(versions))})
    return batch

def iter_properties(client, model_key, elements, *, batch_size=500, property_names=None,
                    checkpoints=None, strict=True, snapshot=None, model_version_utc=None, **options):
    """Возвращает пакеты результатов, включая FailedElementIds/Warnings."""
    snapshot = _export_snapshot(snapshot, model_version_utc)
    for batch in _batches(elements, batch_size):
        _batch_snapshot(batch, snapshot)
        result = snapshot.accept(_run(client, checkpoints, 'load-element-properties',
            snapshot.payload({'TargetModelKey': guid(model_key), 'ElementIds': batch, 'PropertyNames': property_names,
             'BatchSize': min(batch_size, 100)}), model_key, options))
        if strict:
            _strict_batch('load-element-properties', {'ElementIds': batch, 'ModelVersionUtc': snapshot.version}, result)
        yield result

def iter_relations(client, model_key, elements, *, batch_size=500, include_parent=True,
                   include_children=True, max_children=10000, checkpoints=None, strict=True, snapshot=None, model_version_utc=None, **options):
    if not (include_parent or include_children):
        raise ValueError("Нужно запросить родителя или детей")
    snapshot = _export_snapshot(snapshot, model_version_utc)
    def fetch(batch):
        _batch_snapshot(batch, snapshot)
        result = snapshot.accept(_run(client, checkpoints, 'get-element-relations',
            snapshot.payload({'TargetModelKey': guid(model_key), 'ElementIds': batch, 'IncludeParent': include_parent,
             'IncludeChildren': include_children, 'MaxChildren': max_children}), model_key, options))
        if strict:
            if result.get('Truncated') or any(e.get('ChildrenTruncated') for e in result['Elements']):
                if len(batch) == 1:
                    raise IncompleteResult("Даже один элемент превышает лимит детей API", result)
                middle = len(batch)//2
                yield from fetch(batch[:middle]); yield from fetch(batch[middle:])
                return
            _strict_batch('get-element-relations', {'ElementIds': batch, 'ModelVersionUtc': snapshot.version}, result)
        yield result
    for batch in _batches(elements, batch_size):
        yield from fetch(batch)

def write_jsonl(records, destination, *, overwrite=False):
    """Потоковая запись. Неполный результат не публикуется как готовый файл."""
    return _write_jsonl(records, destination, overwrite=overwrite)


def _write_jsonl(records, destination, *, overwrite, before_publish=None, newline=None):
    destination = Path(destination)
    if destination.exists() and not overwrite:
        raise FileExistsError(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    fd, temp = tempfile.mkstemp(prefix='.bim-jsonl-', dir=destination.parent)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8', newline=newline) as stream:
            for record in records:
                stream.write(json.dumps(record, ensure_ascii=False) + '\n')
        if before_publish is not None:
            before_publish(Path(temp))
        publish(temp, destination, overwrite)
        return destination
    finally:
        if os.path.exists(temp):
            os.unlink(temp)

"""Публикация файла без перезаписи, включая диски без поддержки hard link."""
import errno
import hashlib
import json
import os
import shutil
import tempfile
import time


def publish(temp, destination, overwrite=False):
    if overwrite:
        os.replace(temp, destination)
        return
    try:
        os.link(temp, destination)
    except OSError as exc:
        if exc.errno not in {errno.EXDEV, errno.EPERM, errno.EACCES,
                             errno.ENOSYS, errno.ENOTSUP}:
            raise
        # Google Drive/FUSE может не поддерживать hard link. Режим xb сохраняет
        # чужой существующий файл. Копирование на таком диске не атомарно.
        created = False
        try:
            with open(destination, 'xb') as target:
                created = True
                with open(temp, 'rb') as source:
                    shutil.copyfileobj(source, target, 1024 * 1024)
        except BaseException:
            if created:
                os.unlink(destination)
            raise
    os.unlink(temp)


def _atomic_json(path, value):
    fd, temp = tempfile.mkstemp(prefix=".checkpoint-", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(value, stream, ensure_ascii=False)
            stream.flush(); os.fsync(stream.fileno())
        for attempt in range(6):
            try:
                os.replace(temp, path)
                break
            except PermissionError:
                if os.name != 'nt' or attempt == 5:
                    raise
                time.sleep(.02 * (attempt + 1))
    finally:
        if os.path.exists(temp):
            os.unlink(temp)


def _file_sha256(path):
    with path.open("rb") as stream:
        # A large read allocates its requested size even for a tiny shard.
        block_size = min(1024 * 1024, max(8192, os.fstat(stream.fileno()).st_size))
        digest = hashlib.sha256()
        while block := stream.read(block_size):
            digest.update(block)
    return digest.hexdigest()

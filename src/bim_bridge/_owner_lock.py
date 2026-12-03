"""Exclusive OS ownership of a durable export directory."""

import errno
import hashlib
import os
from pathlib import Path
import tempfile

from .errors import BimBridgeError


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

    def __init__(self, directory, *, allow_local_fallback=True):
        self.local_fallback = False
        self.stream = self._open(directory / '.session.lock')
        try:
            self._acquire(self.stream)
        except OSError as error:
            self.stream.close()
            unsupported = {errno.ENOSYS, getattr(errno, 'ENOTSUP', -1), getattr(errno, 'EOPNOTSUPP', -2)}
            if not allow_local_fallback and error.errno in unsupported:
                raise BimBridgeError('LOCK_UNAVAILABLE', 'Export directory requires filesystem locking') from error
            if error.errno not in unsupported:
                raise BimBridgeError('EXPORT_IN_USE', 'Каталог уже используется выгрузкой') from error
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

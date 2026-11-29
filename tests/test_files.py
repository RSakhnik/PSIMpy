import errno
import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from bim_bridge._files import _file_sha256, publish


class FileTests(unittest.TestCase):
    def test_drive_fallback_and_existing_file(self):
        with tempfile.TemporaryDirectory() as folder:
            temp, dest = Path(folder) / 'temp', Path(folder) / 'output'
            temp.write_bytes(b'payload')
            with patch('bim_bridge._files.os.link', side_effect=OSError(errno.ENOTSUP, 'unsupported')):
                publish(temp, dest)
                self.assertEqual(dest.read_bytes(), b'payload')
                self.assertFalse(temp.exists())
                temp.write_bytes(b'new')
                with self.assertRaises(FileExistsError):
                    publish(temp, dest)
                self.assertEqual(dest.read_bytes(), b'payload')

    def test_drive_interruption_removes_partial(self):
        with tempfile.TemporaryDirectory() as folder:
            temp, dest = Path(folder) / 'temp', Path(folder) / 'output'
            temp.write_bytes(b'payload')
            with patch('bim_bridge._files.os.link', side_effect=OSError(errno.ENOTSUP, 'unsupported')):
                with patch('bim_bridge._files.shutil.copyfileobj', side_effect=KeyboardInterrupt):
                    with self.assertRaises(KeyboardInterrupt):
                        publish(temp, dest)
            self.assertFalse(dest.exists())
            self.assertTrue(temp.exists())


    def test_hash_buffer_boundaries_and_late_corruption(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "data"
            for size in (0, 12, 8191, 8192, 8193, 1048575, 1048576, 1048577, 2100000):
                with self.subTest(size=size):
                    payload = b"x" * size
                    path.write_bytes(payload)
                    expected = hashlib.sha256(payload).hexdigest()
                    self.assertEqual(_file_sha256(path), expected)
                    if size > 1048576:
                        with path.open("r+b") as stream:
                            stream.seek(1048576)
                            stream.write(b"y")
                        changed = payload[:1048576] + b"y" + payload[1048577:]
                        self.assertNotEqual(_file_sha256(path), expected)
                        self.assertEqual(_file_sha256(path), hashlib.sha256(changed).hexdigest())

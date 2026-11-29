"""Compatibility checks for existing transport identity and error contracts."""

import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from bim_bridge import BimBridge, Checkpoints, TaskFailed
from bim_bridge._transport_identity import (
    artifact_identity, checkpoint_identity, parallel_identity, paging_identity, relations_identity, spatial_identity,
)
from test_pilot_transport import ChunkSource, TASK
from bim_bridge._chunk_download import download_chunks


class TransportCompatibilityTests(unittest.TestCase):
    def clients(self):
        yield (
            BimBridge("https://example.invalid/bridge/", token="offline-token"),
            "https://example.invalid/bridge",
            "offline-token",
        )
        yield (
            BimBridge.from_pilot(
                "example.invalid/database/", "offline-user", "offline-password",
                adapter="unused-test-adapter.dll",
            ),
            "pilot://example.invalid/database",
            "offline-user",
        )

    def test_legacy_checkpoint_directory_identity(self):
        with tempfile.TemporaryDirectory() as root:
            for client, address, identity in self.clients():
                with self.subTest(address=address):
                    expected = hashlib.sha256(f"{address}\0{identity}".encode()).hexdigest()
                    self.assertEqual(Checkpoints(client, root).directory, Path(root) / expected)

    def test_failed_task_preserves_code_and_redacts_transport_identity(self):
        for client, address, identity in self.clients():
            with self.subTest(address=address):
                task = client.task("11111111-1111-4111-8111-111111111111")
                detail = {"Code": "OFFLINE_FAILURE", "Message": f"RPC failed for {identity}"}
                with patch.object(task, "status", return_value={"State": "FAILED", "TaskError": detail}):
                    with self.assertRaises(TaskFailed) as caught:
                        task.wait()
                self.assertEqual(caught.exception.code, "OFFLINE_FAILURE")
                self.assertIn("RPC failed for [REDACTED]", str(caught.exception))
                self.assertNotIn(identity, str(caught.exception))

    def test_all_legacy_source_encodings(self):
        transport = BimBridge("https://example.invalid/bridge", token="тест+token")._http
        address, secret = "https://example.invalid/bridge", "тест+token"
        path = "/tasks/example/result/content"
        payload = {"z": "геометрия", "a": [2, 1]}
        options = {"priority": 3}
        digest = lambda text: hashlib.sha256(text.encode()).hexdigest()
        cases = {
            "checkpoint": (checkpoint_identity(transport), digest(address + "\0" + secret)),
            "pilot chunks": (checkpoint_identity(transport), digest(address + "\0" + secret)),
            "http resume": (checkpoint_identity(transport, path), digest(address + path + "\0" + secret)),
            "spatial": (spatial_identity(transport),
                        digest(json.dumps([address, secret], sort_keys=True, ensure_ascii=False))),
            "parallel": (parallel_identity(transport),
                         digest(json.dumps([address, secret], sort_keys=True, separators=(",", ":")))),
            "artifact": (artifact_identity(transport, "export-spatial", payload, options),
                         digest(json.dumps([address, secret, "export-spatial", payload, options], sort_keys=True))),
            "paging": (
                paging_identity(transport, payload, options),
                digest(json.dumps([(address, digest(secret)), payload, options],
                                  sort_keys=True, ensure_ascii=False, default=str))),
            "relations": (
                relations_identity(transport, payload, options),
                digest(json.dumps([(address, digest(secret)), payload, options],
                                  sort_keys=True, default=str))),
            "client without transport": (
                paging_identity(None, payload),
                digest(json.dumps([(None, None), payload], sort_keys=True,
                                  ensure_ascii=False, default=str))),
        }
        for name, (actual, previous) in cases.items():
            with self.subTest(format=name):
                self.assertEqual(actual, previous)

    def test_pilot_download_resumes_legacy_partial(self):
        source = ChunkSource(b"0123456789")
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "result"
            data = source.data[:4]
            identity = {
                "Source": hashlib.sha256(b"pilot://example/database\0test-user").hexdigest(),
                "TaskId": TASK,
                "TotalLength": len(source.data),
                "Sha256": source.metadata["Sha256"],
                "ContentEncoding": "identity",
                "ChunkSizeBytes": 4,
                "TotalChunks": 3,
                "Decompress": False,
            }
            Path(str(path) + ".inprogress").write_bytes(data)
            Path(str(path) + ".download.json").write_text(json.dumps({
                "Identity": identity, "Downloaded": 4,
                "PartialSha256": hashlib.sha256(data).hexdigest(),
            }), encoding="utf-8")
            download_chunks(source, TASK, path, source.metadata)
            self.assertEqual(source.calls, [1, 2])
            self.assertEqual(path.read_bytes(), source.data)

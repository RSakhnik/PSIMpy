from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from contextvars import copy_context
from pathlib import Path
import tempfile
from unittest.mock import patch
from types import SimpleNamespace
import unittest

from bim_bridge import BimBridgeError, Task
from bim_bridge._rpc_telemetry import RpcObservation, record_attempt
from bim_bridge._chunk_download import download_chunks
from bim_bridge.pilot import PilotTransport
from test_pilot_transport import ChunkSource, TASK


class RpcTelemetryTests(unittest.TestCase):
    def test_nested_observations_restore_previous_callback_after_failure(self):
        original, outer, inner = [], [], []
        transport = SimpleNamespace(telemetry=original.append)
        callback = transport.telemetry
        with RpcObservation("outer", outer.append) as observation:
            observation.bind(transport)
            record_attempt(transport, {"Attempt": 1, "RetryWaitMs": 25})
            with self.assertRaises(BimBridgeError):
                with RpcObservation("inner", inner.append) as nested:
                    nested.bind(transport)
                    record_attempt(transport, {"Attempt": 1})
                    raise BimBridgeError("TEST_FAILURE", "synthetic failure")
            record_attempt(transport, {"Attempt": 2})
            self.assertIs(transport.telemetry, callback)
        record_attempt(transport, {"Attempt": 3})
        self.assertEqual(original, [{"Attempt": 3}])
        self.assertEqual(outer[0]["Attempts"], [{"Attempt": 1, "RetryWaitMs": 25}, {"Attempt": 2}])
        self.assertEqual(outer[0]["RetryCount"], 1)
        self.assertEqual(outer[0]["RetryWaitMs"], 25)
        self.assertTrue(outer[0]["Success"])
        self.assertFalse(inner[0]["Success"])
        self.assertEqual(inner[0]["ErrorCode"], "TEST_FAILURE")
        self.assertEqual(inner[0]["AttemptCount"], 1)

    def test_overlapping_calls_on_one_transport_keep_attempts_isolated(self):
        original = []
        transport = SimpleNamespace(telemetry=original.append)
        barrier = Barrier(2, timeout=5)

        def call(task_id):
            events = []
            with RpcObservation("GetTaskStatus", events.append, monotonic=True,
                                TaskId=task_id) as observation:
                observation.bind(transport)
                barrier.wait()
                record_attempt(transport, {"TaskId": task_id, "Attempt": 1})
                barrier.wait()
            return events[0]

        with ThreadPoolExecutor(max_workers=2) as pool:
            for task_id, event in zip(("first", "second"), pool.map(call, ("first", "second"))):
                self.assertEqual(event["TaskId"], task_id)
                self.assertEqual(event["Attempts"], [{"TaskId": task_id, "Attempt": 1}])
                self.assertIn("StartMonotonicNs", event)
        self.assertEqual(original, [])
        record_attempt(transport, {"Attempt": 1})
        self.assertEqual(original, [{"Attempt": 1}])

    def test_task_download_preserves_metadata_event_shape_and_callback(self):
        emitted, previous = [], []

        def metadata(method, route):
            self.assertEqual((method, route), ("GET", "/tasks/test/result/metadata"))
            record_attempt(transport, {"Attempt": 1, "RetryWaitMs": 50})
            record_attempt(transport, {"Attempt": 2})
            return {}

        def download(*args, **options):
            record_attempt(transport, {"Attempt": 3})

        transport = SimpleNamespace(json=metadata, download=download, telemetry=previous.append)
        task = Task(SimpleNamespace(_http=transport), "test")
        task.download("synthetic", telemetry={"RpcEventSink": emitted.append})
        self.assertEqual(previous, [{"Attempt": 3}])
        event, = emitted
        self.assertEqual(set(event), {
            "Operation", "TaskId", "TransportType", "StartTime", "EndTime", "WallMs",
            "AttemptCount", "RetryCount", "RetryWaitMs", "Success", "ErrorCode", "Attempts",
        })
        self.assertEqual(event["Operation"], "GetResultMetadata")
        self.assertEqual(event["RetryWaitMs"], 50)
        self.assertEqual(event["AttemptCount"], 2)

    def test_failed_observer_preserves_pilot_rpc_outcome_and_retries(self):
        transport = PilotTransport("pilot/db", "user", "offline", adapter="unused.dll", retries=1)
        transport._process = SimpleNamespace(poll=lambda: None)
        original = BimBridgeError("ORIGINAL", "network", retryable=True)
        def broken(event):
            raise OSError("observer failure")
        transport.telemetry = broken
        transport.journal = broken
        with patch.object(transport, "close"), patch("bim_bridge.pilot.time.sleep"), \
                self.assertLogs("bim_bridge._rpc_telemetry", level="WARNING"):
            with patch.object(transport, "_exchange", return_value={"Ready": True}) as exchange:
                self.assertEqual(transport.rpc("GetHealth"), {"Ready": True})
                self.assertEqual(exchange.call_count, 1)
            with patch.object(transport, "_exchange", side_effect=original) as exchange:
                with self.assertRaises(BimBridgeError) as caught:
                    with RpcObservation("GetHealth", broken) as observation:
                        observation.bind(transport)
                        transport.rpc("GetHealth")
                self.assertIs(caught.exception, original)
                self.assertEqual(exchange.call_count, 2)
        self.assertIs(transport.telemetry, broken)

    def test_pilot_chunks_replace_and_remove_sink_without_using_transport_callback(self):
        source = ChunkSource(b"0123456789")
        transport = PilotTransport("pilot/db", "user", "offline", adapter="unused.dll", retries=1)
        transport._process = SimpleNamespace(poll=lambda: None)
        raw, seen = [], []
        original = raw.append
        transport.telemetry = original
        telemetry = {}
        def second(event):
            seen.append(("second", event["ChunkIndex"], event["AttemptCount"]))
            telemetry.pop("RpcEventSink")
        def first(event):
            seen.append(("first", event["ChunkIndex"], event["AttemptCount"]))
            telemetry["RpcEventSink"] = second
            raise OSError("observer failure")
        telemetry["RpcEventSink"] = first
        with tempfile.TemporaryDirectory() as directory, \
                patch.object(transport, "_exchange", side_effect=source.rpc) as exchange, \
                self.assertLogs("bim_bridge._rpc_telemetry", level="WARNING"):
            path = Path(directory) / "artifact"
            download_chunks(transport, TASK, path, source.metadata, telemetry=telemetry)
            self.assertEqual(path.read_bytes(), source.data)
            self.assertEqual(exchange.call_count, 3)
            other = Path(directory) / "without-observer"
            download_chunks(transport, TASK, other, source.metadata)
            self.assertEqual(other.read_bytes(), source.data)
            self.assertEqual(exchange.call_count, 6)
        self.assertEqual(seen, [("first", 0, 1), ("second", 1, 1)])
        self.assertEqual(raw, [])
        self.assertIs(transport.telemetry, original)

    def test_duplicate_bind_is_rejected_and_publication_is_detached(self):
        original, events = [], []
        transport = SimpleNamespace(telemetry=original.append)
        with RpcObservation("outer", events.append) as observation:
            observation.bind(transport)
            with self.assertRaises(RuntimeError):
                observation.bind(SimpleNamespace())
            record_attempt(transport, {"Attempt": 1})
            captured_context = copy_context()
        captured_context.run(record_attempt, transport, {"Attempt": 2})
        record_attempt(transport, {"Attempt": 3})
        self.assertEqual(events[0]["Attempts"], [{"Attempt": 1}])
        self.assertEqual(original, [{"Attempt": 3}])

    def test_pool_boundary_and_reuse_do_not_leak_observations(self):
        outer, worker, original = [], [], []
        transport = SimpleNamespace(telemetry=original.append)
        def in_pool():
            with RpcObservation("worker", worker.append) as observation:
                observation.bind(transport)
                record_attempt(transport, {"Attempt": 2})
        with ThreadPoolExecutor(max_workers=1) as pool:
            with RpcObservation("outer", outer.append) as observation:
                observation.bind(transport)
                pool.submit(in_pool).result()
                pool.submit(record_attempt, transport, {"Attempt": 3}).result()
                record_attempt(transport, {"Attempt": 1})
        self.assertEqual(outer[0]["Attempts"], [{"Attempt": 1}])
        self.assertEqual(worker[0]["Attempts"], [{"Attempt": 2}])
        self.assertEqual(original, [{"Attempt": 3}])

    def test_system_exit_is_not_swallowed_by_observer_isolation(self):
        transport = SimpleNamespace()
        def stop(event):
            raise KeyboardInterrupt()
        with self.assertRaises(KeyboardInterrupt):
            with RpcObservation("stop", stop) as observation:
                observation.bind(transport)

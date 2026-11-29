"""Cross-language pipeline: real Manager/store/writer/uploader; fake SDK only."""
import json
import os
from pathlib import Path
import queue
import socket
import sys
import subprocess
import tempfile
import threading
import unittest
from bim_bridge import BimBridge
from parallel_support import elements
from spatial_support import MODEL, V1


@unittest.skipUnless(os.environ.get('BIM_BRIDGE_TEST_HARNESS'), 'Build .NET protocol harness first')
class ParallelRoundTripTests(unittest.TestCase):
    def line(self, process):
        response=queue.Queue()
        threading.Thread(target=lambda:response.put(process.stdout.readline()),daemon=True).start()
        text=response.get(timeout=20)
        if not text:
            raise AssertionError('Harness exited: '+process.stderr.read())
        return json.loads(text)

    def test_real_manager_worker_pipeline_and_python_scheduler(self):
        with tempfile.TemporaryDirectory() as directory:
            environment=dict(os.environ,BIM_BRIDGE_HARNESS_ROOT=directory)
            with socket.socket() as listener:
                listener.bind(('127.0.0.1',0));port=listener.getsockname()[1]
            prefix=f'http://127.0.0.1:{port}/bim-bridge/'
            process=subprocess.Popen(['dotnet',os.environ['BIM_BRIDGE_TEST_HARNESS'],'--parallel',prefix,'2'],
                stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,env=environment,
                creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
            client=BimBridge(prefix,token='parallel-test-only-token',poll_interval=.005,http_timeout=10,retries=0)
            try:
                self.assertTrue(self.line(process)['Ready'])
                for meshes in (False,True):
                    with client.export_spatial_parallel(MODEL,Path(directory)/str(meshes),element_ids=elements(20),
                            model_version_utc=V1,include_meshes=meshes,include_normals=meshes,shard_size=1,
                            task_prefetch=6,download_workers=2) as export:
                        export.wait(30)
                        sources=list(export.iter_sources(completion_order=False))
                        self.assertEqual([s['Source'] for s in sources],elements(20))
                        for artifact in export.artifacts():
                            info=artifact.spatial().validate()
                            self.assertEqual(info['Summary']['SourceCount'],1)
                            if meshes:
                                self.assertEqual(list(artifact.spatial().iter_placed_vertices()),
                                                 [(10.,20.,30.),(11.,20.,30.),(10.,21.,30.)])
                        self.assertTrue(all(s['WorkerInstanceId'] for s in export.manifest['Shards']))
                        self.assertGreater(export.summary['WorkerProcessingElementsPerMin'],0)
                        self.assertIsNone(export.summary['SDKActiveElementsPerMin'])
                process.stdin.write('metrics\n');process.stdin.flush();metrics=self.line(process)
                self.assertFalse(metrics['Errors'],metrics['Errors'])
                self.assertEqual(metrics['Manager']['CompletedTasks'],40)
                self.assertEqual(client.statistics()['AssignmentsTotal'],40)
                self.assertEqual(metrics['Manager']['AssignmentsTotal'],40)
                self.assertEqual(metrics['Manager']['ActiveUploads'],0)
                self.assertEqual(metrics['Manager']['ActiveDownloads'],0)
                self.assertGreater(metrics['Manager']['DownloadedBytes'],0)
                self.assertGreater(metrics['Manager']['ManagerShaDurationMs'],0)
                counts=metrics['Manager']['AssignmentsByWorker']
                self.assertGreater(counts['fake-machine:user:durable-0'],counts['fake-machine:user:durable-1'])
                self.assertTrue(all(w['MaxSdkConcurrency']==1 for w in metrics['Workers'].values()))
                self.assertTrue(all(w['MaxPreparedDepth']<=2 for w in metrics['Workers'].values()))
                self.assertGreater(sum(w['UploadOverlapStarts'] for w in metrics['Workers'].values()),0)
            finally:
                client.close()
                if process.poll() is None:
                    try:process.stdin.write('stop\n');process.stdin.flush();process.wait(10)
                    except (OSError,subprocess.TimeoutExpired):process.kill();process.wait(5)
                process.stdin.close();process.stdout.close();process.stderr.close()

    def test_python_process_crash_and_restart_resume_same_remote_tasks_and_ready_files(self):
        with tempfile.TemporaryDirectory() as directory:
            environment=dict(os.environ,BIM_BRIDGE_HARNESS_ROOT=directory)
            with socket.socket() as listener:
                listener.bind(('127.0.0.1',0));port=listener.getsockname()[1]
            prefix=f'http://127.0.0.1:{port}/bim-bridge/'
            host=subprocess.Popen(['dotnet',os.environ['BIM_BRIDGE_TEST_HARNESS'],'--parallel',prefix,'2'],
                stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,env=environment,
                creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
            first=None;client=BimBridge(prefix,token='parallel-test-only-token',poll_interval=.005,http_timeout=10,retries=0)
            destination=Path(directory)/'process-resume'
            environment.update(PARALLEL_TEST_URL=prefix,PARALLEL_TEST_DESTINATION=str(destination))
            setup="""import os,json,time
from bim_bridge import BimBridge
from parallel_support import elements
from spatial_support import MODEL,V1
client=BimBridge(os.environ['PARALLEL_TEST_URL'],token='parallel-test-only-token',poll_interval=.005,http_timeout=10,retries=0)
"""
            try:
                self.assertTrue(self.line(host)['Ready'])
                first=subprocess.Popen([sys.executable,'-u','-c',setup+"""
import bim_bridge._chunk_download as chunks
save_state=chunks._state
def crash_window(path,value):
 if 'shard-000002.' in path.name and value['Downloaded']==0:
  while globals().get('export') is None or export.manifest['CompletedShards']<2:time.sleep(.005)
  print(json.dumps({'Checkpoint':True,'EmptyJournalWindow':True}),flush=True)
  while True:time.sleep(1)
 return save_state(path,value)
chunks._state=crash_window
export=client.export_spatial_parallel(MODEL,os.environ['PARALLEL_TEST_DESTINATION'],element_ids=elements(40),model_version_utc=V1,shard_size=2,task_prefetch=4)
while True:time.sleep(1)
"""],stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,env=environment,
                    creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
                checkpoint=self.line(first)
                self.assertTrue(checkpoint['Checkpoint']);self.assertTrue(checkpoint['EmptyJournalWindow'])
                first.kill();first.wait(5) # abrupt kernel/process exit; no close()/cleanup
                before=json.loads((destination/'manifest.json').read_text(encoding='utf-8'))
                ready={s['ShardId']:(s['TaskId'],(destination/s['Destination']).stat().st_mtime_ns)
                       for s in before['Shards'] if s['State'] in {'READY','CONSUMED'}}
                self.assertTrue(ready)
                resumed=subprocess.run([sys.executable,'-u','-c',setup+"""
with client.export_spatial_parallel(MODEL,os.environ['PARALLEL_TEST_DESTINATION'],element_ids=None,shard_size=2,task_prefetch=4) as export:
 export.wait(30)
 print(json.dumps({'Complete':export.manifest['Complete']}),flush=True)
client.close()
"""],capture_output=True,text=True,env=environment,timeout=40,
                    creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
                diagnostic=json.loads((destination/'manifest.json').read_text(encoding='utf-8'))
                failures=[s for s in diagnostic['Shards'] if s['State']=='FAILED']
                self.assertEqual(resumed.returncode,0,resumed.stdout+resumed.stderr+json.dumps(failures))
                self.assertTrue(json.loads(resumed.stdout)['Complete'])
                after=json.loads((destination/'manifest.json').read_text(encoding='utf-8'))
                self.assertEqual(after['ExportSessionId'],before['ExportSessionId'])
                self.assertEqual(after['CompletedShards'],20)
                self.assertEqual(client.statistics()['AssignmentsTotal'],20)
                for number,(task_id,modified) in ready.items():
                    shard=after['Shards'][number]
                    self.assertEqual(shard['TaskId'],task_id)
                    self.assertEqual((destination/shard['Destination']).stat().st_mtime_ns,modified)
            finally:
                client.close()
                if first is not None:
                    if first.poll() is None:first.kill();first.wait(5)
                    first.stdout.close();first.stderr.close()
                if host.poll() is None:
                    try:host.stdin.write('stop\n');host.stdin.flush();host.wait(10)
                    except (OSError,subprocess.TimeoutExpired):host.kill();host.wait(5)
                host.stdin.close();host.stdout.close();host.stderr.close()
    def test_control_revision_crash_windows_resume_without_new_identity(self):
        import io
        import zipfile

        root = Path(__file__).resolve().parents[1]
        baseline = "216d982e0ad325ec185ebca1a7ef8f5bd578049b"
        sources = subprocess.check_output(
            ["git", "archive", "--format=zip", baseline, "src/bim_bridge"], cwd=root)
        with tempfile.TemporaryDirectory() as directory:
            root_dir = Path(directory)
            old = root_dir / "control"
            with zipfile.ZipFile(io.BytesIO(sources)) as archive:
                archive.extractall(old)
            for window in ("before-submit", "lost-ack", "published"):
                with self.subTest(window=window):
                    self._resume_control_crash(root_dir / window, old, window)

    def _resume_control_crash(self, directory, old, window):
        directory.mkdir()
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
        url = f"http://127.0.0.1:{port}/bim-bridge/"
        destination = directory / "export"
        env = dict(os.environ, BIM_BRIDGE_HARNESS_ROOT=str(directory),
                   PARALLEL_TEST_URL=url, PARALLEL_TEST_DESTINATION=str(destination),
                   PARALLEL_TEST_WINDOW=window)
        flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
        host = subprocess.Popen(
            ["dotnet", os.environ["BIM_BRIDGE_TEST_HARNESS"], "--parallel", url, "1"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True, env=env, creationflags=flags)
        first = None
        client = BimBridge(url, token="parallel-test-only-token", retries=0, poll_interval=.005)
        try:
            self.assertTrue(self.line(host)["Ready"])
            old_env = dict(env, PYTHONPATH=os.pathsep.join(
                (str(old / "src"), os.environ.get("PYTHONPATH", ""))))
            first = subprocess.Popen([sys.executable, "-u", "-c", """
import json, os, time
from pathlib import Path

from bim_bridge import BimBridge, ParallelExport
from parallel_support import elements
from spatial_support import MODEL, V1

assert str(Path(ParallelExport.__init__.__code__.co_filename)).find("control") >= 0
window = os.environ["PARALLEL_TEST_WINDOW"]
def stop(task_id=None):
    print(json.dumps({"At": window, "TaskId": task_id}), flush=True)
    while True:
        time.sleep(1)

submit = ParallelExport._submit_rpc
def paused_submit(self, shard, client, payload):
    if window == "before-submit":
        stop()
    task = submit(self, shard, client, payload)
    if window == "lost-ack":
        stop(task.id)
    return task

validate = ParallelExport._validate
def paused_validate(self, path, metadata):
    result = validate(self, path, metadata)
    if window == "published":
        stop(metadata["TaskId"])
    return result

ParallelExport._submit_rpc = paused_submit
ParallelExport._validate = paused_validate
client = BimBridge(os.environ["PARALLEL_TEST_URL"], token="parallel-test-only-token",
                   retries=0, poll_interval=.005)
export = ParallelExport(client, MODEL, os.environ["PARALLEL_TEST_DESTINATION"],
                        element_ids=elements(1), model_version_utc=V1, shard_size=1)
export.wait(30)
"""], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=old_env,
                creationflags=flags)
            event = self.line(first)
            self.assertEqual(event["At"], window)
            first.kill()
            first.wait(5)
            manifest_path = destination / "manifest.json"
            before = json.loads(manifest_path.read_text(encoding="utf-8"))
            shard = before["Shards"][0]
            published = window == "published"
            self.assertEqual(shard["State"], "DOWNLOADING" if published else "SUBMITTED")
            self.assertEqual(shard["TaskId"], event["TaskId"] if published else None)
            artifact = destination / shard["Destination"]
            modified = artifact.stat().st_mtime_ns if published else None

            with client.export_spatial_parallel(MODEL, destination, shard_size=1) as export:
                export.wait(30)
                after = export.manifest
            recovered = after["Shards"][0]
            self.assertEqual(after["ExportSessionId"], before["ExportSessionId"])
            self.assertEqual(after["ModelVersionUtc"], V1)
            self.assertEqual(recovered["ClientRequestId"], shard["ClientRequestId"])
            if event["TaskId"]:
                self.assertEqual(recovered["TaskId"], event["TaskId"])
            if published:
                self.assertEqual(artifact.stat().st_mtime_ns, modified)
            self.assertTrue(after["Complete"])
            self.assertEqual(client.statistics()["AssignmentsTotal"], 1)
        finally:
            client.close()
            if first is not None:
                if first.poll() is None:
                    first.kill()
                    first.wait(5)
                first.stdout.close()
                first.stderr.close()
            if host.poll() is None:
                try:
                    host.stdin.write("stop\n")
                    host.stdin.flush()
                    host.wait(10)
                except (OSError, subprocess.TimeoutExpired):
                    host.kill()
                    host.wait(5)
            host.stdin.close()
            host.stdout.close()
            host.stderr.close()

    def test_cancellation_recovers_across_processes_at_durable_boundaries(self):
        from unittest.mock import patch
        from bim_bridge import BimBridgeError
        from bim_bridge.parallel import ParallelExportOperations
        from time import monotonic, sleep

        with tempfile.TemporaryDirectory() as directory:
            with socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                port = listener.getsockname()[1]
            url = f"http://127.0.0.1:{port}/bim-bridge/"
            flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
            env = dict(os.environ, BIM_BRIDGE_HARNESS_ROOT=directory, TEST_CANCEL_URL=url)
            host = subprocess.Popen(
                ["dotnet", os.environ["BIM_BRIDGE_TEST_HARNESS"], "--parallel", url, "0"],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                env=env, text=True, creationflags=flags)
            client = BimBridge(url, token="parallel-test-only-token", poll_interval=.005, retries=0)
            try:
                self.assertTrue(self.line(host)["Ready"])
                for window in ("before-rpc", "after-effect", "lost-ack", "before-final-save", "unknown-submit", "reconcile-save", "marker-gap"):
                    with self.subTest(window=window):
                        destination = Path(directory) / window
                        accepted = []
                        submitted = threading.Event()
                        release = threading.Event()
                        submit = ParallelExportOperations.submit

                        def hold_ack(operations, *args):
                            task = submit(operations, *args)
                            accepted.append(task.id)
                            submitted.set()
                            if not release.wait(10):
                                raise TimeoutError("submit barrier")
                            return task

                        with patch("bim_bridge.parallel.eligible_workers", return_value=[{}]):
                            if window in ("unknown-submit", "reconcile-save"):
                                with patch.object(ParallelExportOperations, "submit", hold_ack):
                                    with client.export_spatial_parallel(
                                            MODEL, destination, element_ids=elements(1), model_version_utc=V1, shard_size=1) as export:
                                        try:
                                            self.assertTrue(submitted.wait(5))
                                            export._stop.set()
                                            export._wake.set()
                                        finally:
                                            release.set()
                            else:
                                with client.export_spatial_parallel(
                                        MODEL, destination, element_ids=elements(1), model_version_utc=V1, shard_size=1) as export:
                                    deadline = monotonic() + 5
                                    while not export.manifest["Shards"][0]["TaskId"] and monotonic() < deadline:
                                        sleep(.01)
                        manifest = destination / "manifest.json"
                        before = json.loads(manifest.read_text(encoding="utf-8"))
                        shard = before["Shards"][0]
                        task_id = accepted[0] if accepted else shard["TaskId"]
                        self.assertTrue(task_id)
                        self.assertEqual(client.task(task_id).status()["State"], "QUEUED")
                        if window in ("unknown-submit", "reconcile-save"):
                            self.assertIsNone(shard["TaskId"])
                        process_env = dict(env, TEST_CANCEL_WINDOW=window, TEST_CANCEL_DIR=str(destination))
                        if window == "marker-gap":
                            owner = destination / ".session-owner.json"
                            previous_marker = owner.read_bytes()
                            previous_manifest = manifest.read_bytes()
                            failed_owner = subprocess.run(
                                [sys.executable, "-c", _CRASH_OWNER], env=process_env,
                                capture_output=True, text=True, timeout=20, creationflags=flags)
                            self.assertEqual(failed_owner.returncode, 42, failed_owner.stdout + failed_owner.stderr)
                            self.assertNotEqual(owner.read_bytes(), previous_marker)
                            self.assertEqual(manifest.read_bytes(), previous_manifest)
                            with patch.object(ParallelExportOperations, "cancel") as forbidden:
                                with self.assertRaises(BimBridgeError) as caught:
                                    export.cancel()
                                self.assertEqual(caught.exception.code, "EXPORT_CONFLICT")
                                forbidden.assert_not_called()
                            self.assertEqual(manifest.read_bytes(), previous_manifest)
                            with client.export_spatial_parallel(MODEL, destination, shard_size=1) as fresh:
                                self.assertEqual(fresh.cancel(), [])
                            self.assertEqual(client.task(task_id).status()["State"], "CANCELLED")
                            continue
                        crash = subprocess.run(
                            [sys.executable, "-c", _CRASH_CANCEL], env=process_env,
                            capture_output=True, text=True, timeout=20, creationflags=flags)
                        self.assertEqual(crash.returncode, 41, crash.stdout + crash.stderr)
                        interrupted = json.loads(manifest.read_text(encoding="utf-8"))
                        self.assertEqual(interrupted["Status"], "CANCELLED")
                        remote = client.task(task_id).status()["State"]
                        if window in ("before-rpc", "unknown-submit", "reconcile-save"):
                            self.assertEqual(remote, "QUEUED")
                        else:
                            self.assertEqual(remote, "CANCELLED")
                        if window in ("unknown-submit", "reconcile-save"):
                            self.assertEqual(interrupted["PendingCancellationRequests"], [shard["ClientRequestId"]])
                        else:
                            self.assertEqual(interrupted["PendingCancellations"], [task_id])
                        if window == "lost-ack":
                            second_crash = subprocess.run(
                                [sys.executable, "-c", _CRASH_CANCEL],
                                env=dict(process_env, TEST_CANCEL_WINDOW="before-rpc"),
                                capture_output=True, text=True, timeout=20, creationflags=flags)
                            self.assertEqual(second_crash.returncode, 41, second_crash.stdout + second_crash.stderr)
                            pending = json.loads(manifest.read_text(encoding="utf-8"))
                            self.assertEqual(pending["PendingCancellations"], [task_id])
                        recovered = subprocess.run(
                            [sys.executable, "-c", _RECOVER_CANCEL], env=process_env,
                            capture_output=True, text=True, timeout=20, creationflags=flags)
                        self.assertEqual(recovered.returncode, 0, recovered.stdout + recovered.stderr)
                        after = json.loads(manifest.read_text(encoding="utf-8"))
                        self.assertEqual(after["Shards"][0]["TaskId"], task_id)
                        self.assertEqual(after["Shards"][0]["ClientRequestId"], shard["ClientRequestId"])
                        self.assertEqual(after["ModelVersionUtc"], before["ModelVersionUtc"])
                        self.assertTrue(after["Shards"][0]["CancelAcknowledged"])
                        self.assertEqual(after["PendingCancellations"], [])
                        self.assertEqual(after["PendingCancellationRequests"], [])
                        self.assertEqual(client.task(task_id).status()["State"], "CANCELLED")
                        result = client.task(task_id).cancel()
                        self.assertEqual((result["TaskId"], result["State"]), (task_id, "CANCELLED"))
                        with self.assertRaises(BimBridgeError) as caught:
                            client.export_spatial_parallel(MODEL, destination, shard_size=1)
                        self.assertEqual(caught.exception.code, "EXPORT_CANCELLED")
            finally:
                client.close()
                if host.poll() is None:
                    try:
                        host.stdin.write("stop\n")
                        host.stdin.flush()
                        host.wait(10)
                    except (OSError, subprocess.TimeoutExpired):
                        host.kill()
                        host.wait(5)
                host.stdin.close()
                host.stdout.close()
                host.stderr.close()


_CANCEL_SETUP = """
import os
from bim_bridge import BimBridge
from bim_bridge._parallel_operations import ParallelExportOperations
from bim_bridge._parallel_storage import ParallelExportStorage
from spatial_support import MODEL
client = BimBridge(os.environ["TEST_CANCEL_URL"], token="parallel-test-only-token",
                   poll_interval=.005, retries=0)
destination = os.environ["TEST_CANCEL_DIR"]
"""

_CRASH_CANCEL = _CANCEL_SETUP + """
from bim_bridge import BimBridgeError, ParallelExport
window = os.environ["TEST_CANCEL_WINDOW"]
if window in ("unknown-submit", "reconcile-save"):
    # This harness deliberately has no workers: keep the accepted task queued
    # and prevent normal intake while opening the pre-cancellation checkpoint.
    import bim_bridge.parallel as parallel
    parallel.eligible_workers = lambda *args: [{}]
    ParallelExport._schedule_submits = lambda *args: None
failure = OSError("cannot save reconciled TaskId")
cancel = ParallelExportOperations.cancel
save = ParallelExportStorage.save_manifest

def interrupt_rpc(self, task_id):
    assert window != "reconcile-save", "DELETE crossed failed TaskId barrier"
    if window == "before-rpc":
        os._exit(41)
    result = cancel(self, task_id)
    if window == "after-effect":
        os._exit(41)
    if window == "lost-ack":
        raise BimBridgeError("TRANSPORT_ERROR", "lost ACK", retryable=True)
    return result

def interrupt_save(self, manifest):
    shard = manifest["Shards"][0]
    if window == "reconcile-save" and manifest["Status"] == "CANCELLED" and shard.get("TaskId"):
        raise failure
    if window == "before-final-save" and shard.get("CancelAcknowledged"):
        os._exit(41)
    save(self, manifest)
    if window == "lost-ack" and shard.get("CancelError"):
        os._exit(41)
    if window == "unknown-submit" and manifest.get("PendingCancellationRequests"):
        os._exit(41)

ParallelExportOperations.cancel = interrupt_rpc
ParallelExportStorage.save_manifest = interrupt_save
with client.export_spatial_parallel(MODEL, destination, shard_size=1) as export:
    try:
        export.cancel()
    except OSError as error:
        assert window == "reconcile-save" and error is failure
        assert export._storage.owner.stream.closed
        raise SystemExit(41)
raise AssertionError("crash point was not reached")
"""

_RECOVER_CANCEL = _CANCEL_SETUP + """
import json
from pathlib import Path
cancel = ParallelExportOperations.cancel

def check_manifest(self, task_id):
    document = json.loads((Path(destination) / "manifest.json").read_text(encoding="utf-8"))
    assert document["Shards"][0]["TaskId"] == task_id
    assert task_id in document["PendingCancellations"]
    return cancel(self, task_id)

ParallelExportOperations.cancel = check_manifest
with client.export_spatial_parallel(MODEL, destination, shard_size=1) as export:
    assert export.manifest["Status"] == "CANCELLED"
    assert export._thread is None
    assert export.cancel() == []
    assert export.cancel() == []
"""


_CRASH_OWNER = _CANCEL_SETUP + """
def interrupt_save(self, manifest):
    os._exit(42)

ParallelExportStorage.save_manifest = interrupt_save
client.export_spatial_parallel(MODEL, destination, shard_size=1)
raise AssertionError("claim crash point was not reached")
"""

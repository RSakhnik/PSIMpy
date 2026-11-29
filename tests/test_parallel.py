import json
import errno
import os
from unittest.mock import patch
from pathlib import Path
import tempfile
import threading
import time
import unittest

from bim_bridge import BimBridgeError, ParallelExport
from parallel_support import Client, FakeTask, Farm, elements
from spatial_support import MODEL, V1


class ParallelTests(unittest.TestCase):
    def setUp(self):
        self.directory=tempfile.TemporaryDirectory();self.farms=[];self.exports=[]
    def tearDown(self):
        for export in self.exports:export.close()
        for farm in self.farms:farm.close()
        self.directory.cleanup()
    def farm(self, *args, **options):
        farm=Farm(*args,**options);self.farms.append(farm);return farm
    def start(self, farm, *, count=9, **options):
        args=dict(element_ids=elements(count),shard_size=1,poll_interval=.003)
        args.update(options)
        export=ParallelExport(farm.client(),MODEL,self.directory.name,**args);self.exports.append(export);return export
    def test_one_worker_many_shards_and_snapshot_pinned_before_submission(self):
        farm=self.farm(1);export=self.start(farm).wait(10)
        self.assertTrue(export.manifest['Complete']);self.assertEqual(len(farm.jobs),9)
        self.assertGreater(export.manifest['SnapshotPinWallMs'],0)
        self.assertGreater(export.manifest['SelectionShardingWallMs'],0)
        self.assertGreater(export.manifest['SchedulerWaitWallMs'],0)
        self.assertTrue(all(s['MonitoringRpcWallMs']>0 for s in export.manifest['Shards']))
        self.assertEqual(export.summary['TaskPrefetch'],2)
        self.assertLessEqual(farm.max_outstanding,2)
        for job in farm.jobs.values():
            self.assertEqual(job['payload']['ModelVersionUtc'],V1)
            self.assertIsNone(job['options']['preferred_worker_instance_id'])
        self.assertEqual(len(list(export.iter_sources(completion_order=False))),9)

    def test_slow_status_does_not_block_other_submissions(self):
        farm=self.farm(2,sdk=.003,upload=.001)
        entered=threading.Event();release=threading.Event();original=FakeTask.status
        def stalled(task):
            if task.client.farm is farm and farm.jobs[task.id]['index']==0 and not entered.is_set():
                entered.set();release.wait(3)
            return original(task)
        with patch.object(FakeTask,'status',stalled):
            export=self.start(farm,count=8,task_prefetch=2)
            try:
                self.assertTrue(entered.wait(3))
                deadline=time.monotonic()+2
                while len(farm.jobs)<=2 and time.monotonic()<deadline:time.sleep(.005)
                self.assertGreater(len(farm.jobs),2)
                self.assertFalse(release.is_set())
            finally:release.set()
            export.wait(10)
        self.assertLessEqual(farm.max_outstanding,2)

    def test_slow_metadata_does_not_block_other_submissions(self):
        farm=self.farm(2,sdk=.002,upload=.001)
        entered=threading.Event();release=threading.Event();original=FakeTask.metadata
        def stalled(task):
            if task.client.farm is farm and farm.jobs[task.id]['index']==0 and not entered.is_set():
                entered.set();release.wait(3)
            return original(task)
        with patch.object(FakeTask,'metadata',stalled):
            export=self.start(farm,count=8,task_prefetch=2,result_prefetch=3)
            try:
                self.assertTrue(entered.wait(3))
                deadline=time.monotonic()+2
                while len(farm.jobs)<=2 and time.monotonic()<deadline:time.sleep(.005)
                self.assertGreater(len(farm.jobs),2)
            finally:release.set()
            export.wait(10)
        self.assertTrue(export.manifest['Complete'])

    def test_failed_submit_duration_and_request_identity_survive_retry(self):
        farm=self.farm();farm.lost_submit=True
        export=self.start(farm,count=5).wait(10)
        events=[e for e in export.profile().data['RpcEvents'] if e['Operation']=='SubmitTask']
        self.assertTrue(any(not e['Success'] for e in events))
        self.assertTrue(any(e['Success'] for e in events))
        self.assertEqual(len(farm.jobs),5)
        self.assertEqual(len(farm.requests),5)
        self.assertTrue(all(s['SubmitWallMs']>0 for s in export.manifest['Shards']))
        self.assertTrue(all(s['ClientRequestId'] in farm.requests for s in export.manifest['Shards']))
        first=export.manifest['Shards'][0]
        self.assertAlmostEqual(first['SubmitWallMs'],sum(e['WallMs'] for e in events if e['ShardId']==0),places=3)

    def test_failed_status_and_metadata_keep_separate_rpc_events(self):
        farm=self.farm();farm.status_failure_once=0
        failed_metadata=[False];original=FakeTask.metadata
        def metadata(task):
            if farm.jobs[task.id]['index']==1 and not failed_metadata[0]:
                failed_metadata[0]=True
                raise BimBridgeError('TRANSPORT_ERROR','metadata interrupted',retryable=True)
            return original(task)
        with patch.object(FakeTask,'metadata',metadata):
            export=self.start(farm,count=4).wait(10)
        events=export.profile().data['RpcEvents']
        failures=[e for e in events if not e['Success']]
        self.assertTrue(any(e['Operation']=='GetTaskStatus' for e in failures))
        self.assertTrue(any(e['Operation']=='GetResultMetadata' for e in failures))
        self.assertTrue(all(e['WallMs']>=0 and e['ErrorCode']=='TRANSPORT_ERROR' for e in failures))
        self.assertTrue(export.manifest['Complete'])

    def test_submission_pool_and_unknown_requests_are_bounded(self):
        farm=self.farm(3,sdk=.003)
        entered=threading.Event();release=threading.Event();guard=threading.Lock()
        current=[0];peak=[0];original=Client.submit
        def stalled(client,*args,**kwargs):
            with guard:
                current[0]+=1;peak[0]=max(peak[0],current[0]);entered.set()
            try:
                release.wait(2)
                return original(client,*args,**kwargs)
            finally:
                with guard:current[0]-=1
        with patch.object(Client,'submit',stalled):
            export=self.start(farm,count=40,task_prefetch=3)
            try:
                self.assertTrue(entered.wait(3));time.sleep(.04)
                self.assertLessEqual(peak[0],3)
                self.assertLessEqual(len(farm.jobs),3)
            finally:release.set()
            export.wait(15)
        self.assertEqual(len(farm.jobs),40)

    def test_close_drains_rpc_then_resume_reconciles_manifest(self):
        farm=self.farm(2,sdk=.002)
        entered=threading.Event();release=threading.Event();original=FakeTask.status
        def stalled(task):
            if farm.jobs[task.id]['index']==0 and not entered.is_set():
                entered.set();release.wait(3)
            return original(task)
        with patch.object(FakeTask,'status',stalled):
            export=self.start(farm,count=8,task_prefetch=2)
            self.assertTrue(entered.wait(3))
            closer=threading.Thread(target=export.close)
            closer.start();time.sleep(.02)
            self.assertTrue(closer.is_alive())
            release.set();closer.join(4)
            self.assertFalse(closer.is_alive())
        self.assertFalse(any(t.name.startswith(('psimpy-submit','psimpy-monitor'))
                             for t in threading.enumerate()))
        resumed=self.start(farm,count=8,element_ids=None).wait(10)
        self.assertTrue(resumed.manifest['Complete'])
        self.assertEqual(len(farm.jobs),8)
    def test_simultaneous_close_and_cancel_drains_then_cancels(self):
        from concurrent.futures import ThreadPoolExecutor

        farm = self.farm(1, sdk=.002)
        entered, release = threading.Event(), threading.Event()
        status = FakeTask.status

        def stalled(task):
            entered.set()
            if not release.wait(5):
                raise TimeoutError("test did not release monitor")
            return status(task)

        with patch.object(FakeTask, "status", stalled):
            export = self.start(farm, count=5, task_prefetch=1)
            try:
                self.assertTrue(entered.wait(5))
                with ThreadPoolExecutor(max_workers=2) as pool:
                    closer = pool.submit(export.close)
                    canceler = pool.submit(export.cancel)
                    try:
                        self.assertTrue(export._stop.wait(3))
                        self.assertTrue(export._cancel.wait(3))
                        self.assertFalse(closer.done())
                        self.assertFalse(canceler.done())
                    finally:
                        release.set()
                    self.assertIsNone(closer.result(5))
                    self.assertEqual(canceler.result(5), [])
            finally:
                release.set()
        self.assertEqual(export.manifest["Status"], "CANCELLED")
        self.assertEqual(len(farm.jobs), 1)
        self.assertTrue(export.manifest["Shards"][0]["CancelAcknowledged"])
        self.assertTrue(export._storage.owner.stream.closed)

    def _close_with_pending_task(self, farm, **options):
        from concurrent.futures import ThreadPoolExecutor

        entered, release = threading.Event(), threading.Event()
        status = FakeTask.status

        def stalled(task):
            entered.set()
            if not release.wait(5):
                raise TimeoutError("test did not release monitor")
            return status(task)

        with patch.object(FakeTask, "status", stalled):
            export = self.start(farm, count=5, task_prefetch=1, **options)
            try:
                self.assertTrue(entered.wait(5))
                with ThreadPoolExecutor(max_workers=1) as pool:
                    closing = pool.submit(export.close)
                    try:
                        self.assertTrue(export._stop.wait(3))
                    finally:
                        release.set()
                    closing.result(5)
            finally:
                release.set()
        self.assertEqual(export.manifest["Status"], "STOPPED")
        return export

    def test_cancel_after_close_is_durable_and_repeatable(self):
        from concurrent.futures import ThreadPoolExecutor

        farm = self.farm(1, sdk=.01)
        export = self._close_with_pending_task(farm)
        calls = []
        cancel = FakeTask.cancel

        def tracked(task):
            calls.append(task.id)
            return cancel(task)

        with patch.object(FakeTask, "cancel", tracked):
            with ThreadPoolExecutor(max_workers=2) as pool:
                self.assertEqual(list(pool.map(lambda _: export.cancel(), range(2))), [[], []])
        export.close()
        saved = json.loads((Path(self.directory.name) / "manifest.json").read_text(encoding="utf-8"))
        self.assertEqual(saved["Status"], "CANCELLED")
        self.assertEqual(calls, [saved["Shards"][0]["TaskId"]])
        with self.assertRaises(BimBridgeError) as caught:
            self.start(farm, element_ids=None)
        self.assertEqual(caught.exception.code, "EXPORT_CANCELLED")

    def test_stale_cancel_cannot_overwrite_resumed_session(self):
        farm = self.farm(1, sdk=.01)
        stale = self._close_with_pending_task(farm)
        resumed = self.start(farm, element_ids=None).wait(10)
        path = Path(self.directory.name) / "manifest.json"
        before = path.read_bytes()
        with patch.object(FakeTask, "cancel", side_effect=AssertionError("stale remote cancel")):
            with self.assertRaises(BimBridgeError) as caught:
                stale.cancel()
        self.assertEqual(caught.exception.code, "EXPORT_CONFLICT")
        self.assertEqual(path.read_bytes(), before)
        self.assertTrue(resumed.manifest["Complete"])

    def test_repeated_cancel_retries_only_unacknowledged_tasks(self):
        farm = self.farm(1, sdk=.01)
        export = self._close_with_pending_task(farm)
        task_id = export.manifest["Shards"][0]["TaskId"]
        cancel = FakeTask.cancel
        calls = []

        def uncertain(task):
            calls.append(task.id)
            if len(calls) == 1:
                raise BimBridgeError("TRANSPORT_ERROR", "ambiguous cancel", retryable=True)
            return cancel(task)

        with patch.object(FakeTask, "cancel", uncertain):
            self.assertEqual(export.cancel(), [task_id])
            self.assertEqual(export.manifest["Status"], "CANCELLED")
            self.assertEqual(export.cancel(), [])
            self.assertEqual(export.cancel(), [])
        self.assertEqual(calls, [task_id, task_id])

    def test_cancel_only_recovery_requires_matching_terminal_manager_response(self):
        farm = self.farm(1, sdk=.01)
        export = self._close_with_pending_task(farm)
        task_id = export.manifest["Shards"][0]["TaskId"]
        with patch.object(FakeTask, "cancel", side_effect=[
                None,
                {"TaskId": task_id, "State": "CANCEL_REQUESTED", "CancellationRequested": True},
                {"TaskId": MODEL, "State": "CANCELLED"},
                BimBridgeError("TASK_NOT_FOUND", "unknown"),
                {"TaskId": task_id, "State": "CANCELLED"}]):
            self.assertEqual(export.cancel(), [task_id])
            self.assertFalse(export.manifest["Shards"][0]["CancelAcknowledged"])
            # A legacy v1 crash can have CANCELLED without pending lists.
            path = Path(self.directory.name) / "manifest.json"
            legacy = json.loads(path.read_text(encoding="utf-8"))
            legacy.pop("PendingCancellations")
            legacy.pop("PendingCancellationRequests")
            legacy["Shards"][0].pop("CancelAcknowledged")
            path.write_text(json.dumps(legacy), encoding="utf-8")
            recovered = self.start(farm, element_ids=None)
            self.assertIsNone(recovered._thread)
            self.assertEqual(recovered.manifest["PendingCancellations"], [task_id])
            for code in ("CANCEL_PENDING", "INVALID_RESPONSE", "TASK_NOT_FOUND"):
                self.assertEqual(recovered.cancel(), [task_id])
                self.assertEqual(recovered.manifest["Shards"][0]["CancelError"]["Code"], code)
            self.assertEqual(recovered.cancel(), [])
            self.assertTrue(recovered.manifest["Shards"][0]["CancelAcknowledged"])

    @unittest.skipUnless(os.environ.get('BIM_BRIDGE_TEST_HARNESS'), 'Requires the full suite and control revision')
    def test_stale_cancel_is_fenced_after_older_client_finishes(self):
        import subprocess
        from types import ModuleType

        farm = self.farm(1, sdk=.01)
        old_handle = self._close_with_pending_task(farm)
        source = subprocess.check_output(["git", "show", "216d982e0ad325ec185ebca1a7ef8f5bd578049b:src/bim_bridge/parallel.py"],
                                         cwd=Path(__file__).resolve().parents[1])
        older_client = ModuleType("bim_bridge._parallel_control_test")
        older_client.__package__ = 'bim_bridge'
        exec(compile(source, "control-parallel.py", "exec"), older_client.__dict__)
        directory = Path(self.directory.name)
        marker = directory / ".session-owner.json"
        generation = marker.read_bytes()
        with older_client.ParallelExport(farm.client(), MODEL, directory, shard_size=1,
                                         poll_interval=.003) as resumed:
            self.assertTrue(resumed.wait(10).manifest["Complete"])
        self.assertEqual(marker.read_bytes(), generation)
        manifest = directory / "manifest.json"
        before = manifest.read_bytes()
        with patch.object(FakeTask, "cancel") as cancel:
            with self.assertRaises(BimBridgeError) as caught:
                old_handle.cancel()
        self.assertEqual(caught.exception.code, "EXPORT_CONFLICT")
        cancel.assert_not_called()
        self.assertEqual(manifest.read_bytes(), before)

    def test_missing_corrupt_and_mismatched_owner_marker_fail_closed(self):
        farm = self.farm(1, sdk=.01)
        export = self._close_with_pending_task(farm)
        directory = Path(self.directory.name)
        marker = directory / ".session-owner.json"
        manifest = directory / "manifest.json"
        before = manifest.read_bytes()
        for value in (None, "{", '"wrong-owner"'):
            with self.subTest(value=value), patch.object(FakeTask, "cancel") as cancel:
                if value is None:
                    marker.unlink()
                else:
                    marker.write_text(value, encoding="utf-8")
                with self.assertRaises(BimBridgeError) as caught:
                    export.cancel()
                self.assertEqual(caught.exception.code, "EXPORT_CONFLICT")
                cancel.assert_not_called()
                self.assertTrue(export._storage.owner.stream.closed)
                self.assertEqual(manifest.read_bytes(), before)
        self.assertTrue(self.start(farm, element_ids=None).wait(10).manifest["Complete"])

    def test_failed_manifest_publication_after_claim_fences_old_owner(self):
        from bim_bridge._parallel_storage import ParallelExportStorage

        farm = self.farm(1, sdk=.01)
        export = self._close_with_pending_task(farm)
        directory = Path(self.directory.name)
        marker = directory / ".session-owner.json"
        manifest = directory / "manifest.json"
        generation, before = marker.read_bytes(), manifest.read_bytes()
        with patch.object(ParallelExportStorage, "save_manifest", side_effect=OSError("before replace")):
            with self.assertRaises(OSError):
                self.start(farm, element_ids=None)
        self.assertNotEqual(marker.read_bytes(), generation)
        self.assertEqual(manifest.read_bytes(), before)
        with patch.object(FakeTask, "cancel") as cancel:
            with self.assertRaises(BimBridgeError) as caught:
                export.cancel()
        self.assertEqual(caught.exception.code, "EXPORT_CONFLICT")
        cancel.assert_not_called()
        self.assertTrue(self.start(farm, element_ids=None).wait(10).manifest["Complete"])

    def test_two_workers_out_of_order_and_parallel_downloads(self):
        farm=self.farm(2,sdk=.015,upload=.005,download=.01,slow_first=True)
        export=self.start(farm,count=12,task_prefetch=4)
        order=[artifact.task_id for artifact in export.artifacts()]
        self.assertTrue(export.manifest['Complete'])
        self.assertNotEqual(order[0],next(iter(farm.jobs)))
        self.assertGreater(farm.max_downloads,1);self.assertLessEqual(farm.max_downloads,2)
        self.assertLessEqual(farm.max_outstanding,4)

    def test_two_worker_sdk_upload_and_download_overlap(self):
        farm=self.farm(2,sdk=.04,upload=.08,download=.03,slow_first=True)
        export=self.start(farm,count=12,task_prefetch=4)
        self.assertEqual(len(list(export.artifacts())),12)
        events=list(farm.timeline)
        def spans(start,end):
            opened={};result=[]
            for kind,task,worker,at in events:
                if kind==start:opened[task]=(at,worker)
                elif kind==end and task in opened:
                    begun,owner=opened.pop(task);result.append((task,owner,begun,at))
            return result
        sdk=spans('sdk-start','sdk-end')
        uploads=spans('upload-start','upload-end')
        downloads=spans('download-start','download-end')
        self.assertEqual(len(sdk),12)
        self.assertEqual(len(uploads),12)
        self.assertEqual(len(downloads),12)
        def overlap(a,b):return a[2]<b[3] and b[2]<a[3]
        first=min(sdk,key=lambda item:farm.jobs[item[0]]['index'])
        self.assertTrue(any(item[0]!=first[0] and item[3]<first[3] for item in sdk))
        self.assertTrue(any(overlap(a,b) for a in sdk for b in uploads))
        self.assertTrue(any(overlap(a,b) for a in sdk for b in downloads))
        self.assertTrue(export.manifest['Complete'])
    def test_deterministic_reader_order_does_not_block_scheduler(self):
        farm=self.farm(2,slow_first=True);export=self.start(farm)
        order=[a.task_id for a in export.artifacts(completion_order=False)]
        self.assertEqual(order,[s['TaskId'] for s in export.manifest['Shards']])
    def test_failed_shard_does_not_mark_export_complete(self):
        farm=self.farm();farm.fail_first=True;export=self.start(farm)
        with self.assertRaises(BimBridgeError):export.wait(10)
        self.assertFalse(export.manifest['Complete']);self.assertEqual(export.manifest['FailedShards'],1)
        self.assertEqual(export.manifest['CompletedShards'],8)
    def test_worker_disappears_and_task_requeued_to_other_worker(self):
        farm=self.farm();farm.disappear_once=True;export=self.start(farm).wait(10)
        self.assertTrue(export.manifest['Complete']);self.assertEqual(farm.requeues,1)
        self.assertEqual(len(farm.jobs),9)
        attempts=export.profile().data['Attempts']
        self.assertEqual(len(attempts),10)
        prior=[item for item in attempts if (item.get('Error') or {}).get('Code')=='LEASE_EXPIRED']
        self.assertEqual(len(prior),1)
        self.assertEqual(prior[0]['QueueWaitMs'],0.5)
        self.assertNotEqual(prior[0]['AssignmentId'],
                            next(item['AssignmentId'] for item in attempts
                                 if item['TaskId']==prior[0]['TaskId'] and item is not prior[0]))
    def test_interrupted_download_resumes_from_next_chunk(self):
        farm=self.farm();farm.interrupt_once=0;export=self.start(farm).wait(10)
        task_id=next(iter(farm.jobs))
        self.assertEqual(farm.downloads[task_id],2)
        self.assertEqual(farm.chunk_reads[task_id,0],1)
        self.assertEqual(farm.chunk_reads[task_id,1],2)
        attempts=export.manifest['Shards'][0]['DownloadAttempts']
        self.assertEqual([a['Success'] for a in attempts],[False,True])
        self.assertGreater(attempts[0]['DownloadWallMs'],0)
        self.assertEqual(len(export.profile().data['DownloadAttempts']),10)
    def test_restart_reuses_completed_artifacts_and_unfinished_task_ids(self):
        farm=self.farm(sdk=.03,download=.01);export=self.start(farm,count=15)
        deadline=time.monotonic()+5
        while not export.manifest['CompletedShards'] and time.monotonic()<deadline:time.sleep(.01)
        export.close();before=export.manifest;submitted=len(farm.jobs);downloads=dict(farm.downloads)
        ready={s['TaskId'] for s in before['Shards'] if s['State']=='READY'}
        self.assertTrue(ready)
        resumed=self.start(farm,count=15).wait(10)
        self.assertEqual(len(farm.jobs),15)
        for task_id in ready:self.assertEqual(farm.downloads[task_id],downloads[task_id])
        self.assertEqual(resumed.manifest['ExportSessionId'],before['ExportSessionId'])
    def test_verified_local_export_reused_offline(self):
        farm=self.farm();self.start(farm).wait(10)
        client=farm.client()
        def offline(*args,**kwargs):raise AssertionError('network used')
        client.health=client.workers=client.task=offline
        export=ParallelExport(client,MODEL,self.directory.name,shard_size=1);self.exports.append(export)
        export.wait(5);self.assertTrue(export.manifest['Complete'])
    def test_only_expired_shard_is_resubmitted_with_same_snapshot(self):
        farm=self.farm();farm.expire_once=0;export=self.start(farm).wait(10)
        self.assertEqual(len(farm.jobs),10)
        self.assertEqual(sum(s['RetryCount'] for s in export.manifest['Shards']),1)
        self.assertEqual({j['payload']['ModelVersionUtc'] for j in farm.jobs.values()},{V1})
    def test_snapshot_mismatch_fails_integrity_gate(self):
        farm=self.farm();farm.bad_version='2026-01-02T00:00:00Z';export=self.start(farm)
        with self.assertRaises(BimBridgeError):export.wait(10)
        self.assertFalse(export.manifest['Complete'])
        self.assertTrue(all(s['Error']['Code']=='MODEL_CHANGED' for s in export.manifest['Shards']))
    def test_cancel_entire_export_stops_submissions_and_cancels_remote(self):
        farm=self.farm(sdk=.2);export=self.start(farm,count=30)
        time.sleep(.05);export.cancel();count=len(farm.jobs);time.sleep(.05)
        self.assertEqual(len(farm.jobs),count)
        self.assertTrue(all(j['State'] in {'CANCELLED','COMPLETED'} for j in farm.jobs.values()))
        self.assertEqual(export.manifest['Status'],'CANCELLED')
        self.assertFalse(export.manifest['Complete'])
    def test_lost_submit_response_keeps_idempotency_key_and_prefetch_bound(self):
        farm=self.farm();farm.lost_submit=True;export=self.start(farm).wait(10)
        self.assertEqual(len(farm.jobs),9)
        self.assertGreater(farm.submit_calls,9);self.assertLessEqual(farm.max_outstanding,4)
    def test_capability_and_model_filtering_and_legacy_manager(self):
        farm=self.farm();client=farm.client();client.health=lambda:{'Capabilities':[]}
        with self.assertRaises(BimBridgeError) as error:
            ParallelExport(client,MODEL,self.directory.name,element_ids=elements(1),model_version_utc=V1)
        self.assertEqual(error.exception.code,'CAPABILITY_NOT_AVAILABLE');self.assertFalse(farm.jobs)
    def test_session_owner_lock_and_changed_selection_rejected(self):
        farm=self.farm(sdk=.05);export=self.start(farm)
        with self.assertRaises(BimBridgeError) as error:self.start(farm)
        self.assertEqual(error.exception.code,'EXPORT_IN_USE')
        export.wait(10)
        with self.assertRaises(BimBridgeError) as error:self.start(farm,count=8)
        self.assertEqual(error.exception.code,'EXPORT_CONFLICT')
    def test_output_byte_quota_fails_without_publishing_unverified_file(self):
        farm=self.farm();export=self.start(farm,max_output_bytes=10)
        with self.assertRaises(BimBridgeError):export.wait(10)
        self.assertFalse(list(Path(self.directory.name).glob('*.bbsp')))
        self.assertTrue(all(s['Error']['Code']=='RESOURCE_LIMIT' for s in export.manifest['Shards']))

    def test_full_mesh_shards_remain_independent_and_duplicate_bytes_measured(self):
        farm=self.farm();export=self.start(farm,count=6,include_meshes=True).wait(10)
        diagnostic=export.mesh_duplication()
        self.assertEqual(diagnostic['MeshDefinitions'],6)
        self.assertEqual(diagnostic['UniqueMeshDefinitions'],1)
        self.assertEqual(diagnostic['TotalMeshBufferBytes'],144)
        self.assertEqual(diagnostic['RepeatedMeshBufferBytes'],120)
        for artifact in export.artifacts():
            self.assertEqual(list(artifact.spatial().iter_placed_vertices()),[(10.,20.,30.),(11.,22.,33.)])
        self.assertEqual([s['Source'] for s in export.iter_sources(completion_order=False)],elements(6))

    def test_faster_worker_naturally_pulls_more_shards(self):
        farm=self.farm(2,sdk=.02,upload=.001,download=.0001,slow_worker=True)
        self.start(farm,count=30,task_prefetch=8).wait(10)
        self.assertGreater(farm.assignments[0],farm.assignments[1])

    def test_cancel_is_terminal_and_resume_uses_close_instead(self):
        farm=self.farm(sdk=.2);export=self.start(farm,count=30);time.sleep(.03);export.cancel()
        with self.assertRaises(BimBridgeError) as error:self.start(farm,count=30)
        self.assertEqual(error.exception.code,'EXPORT_CANCELLED')
        self.assertEqual(export.manifest['PendingCancellations'],[])

    def test_download_transport_pool_is_bounded_reused_and_closed(self):
        farm=self.farm(download=.01);client=farm.client();created=[];closed=[]
        def fork():
            clone=farm.client();clone.close=lambda:closed.append(clone)
            created.append(clone);return clone
        client._parallel_fork=fork
        export=ParallelExport(client,MODEL,self.directory.name,element_ids=elements(12),shard_size=1,poll_interval=.003)
        self.exports.append(export);export.wait(10)
        self.assertGreater(len(export._operations._download_clients),0)
        self.assertLessEqual(len(export._operations._download_clients),2)
        self.assertLessEqual(len(created),2+export._submit_workers+export._monitor_workers)
        self.assertEqual(len(closed),len(created))

    def test_repeated_source_ids_are_deduplicated_across_shard_boundaries(self):
        farm=self.farm();source=elements(4)
        export=self.start(farm,element_ids=iter(source+source),count=4).wait(10)
        self.assertEqual(export.manifest['ShardCount'],4)
        self.assertEqual([s['Source'] for s in export.iter_sources(completion_order=False)],source)
        self.assertEqual(len(farm.jobs),4)
    def test_selection_limit_fails_before_any_remote_submission(self):
        farm=self.farm()
        with self.assertRaises(BimBridgeError) as error:self.start(farm,count=10,max_source_elements=3)
        self.assertEqual(error.exception.code,'RESOURCE_LIMIT')
        self.assertFalse(farm.jobs)
        self.assertTrue(self.start(farm,count=10).wait(10).manifest['Complete'])

    def test_corrupt_manifest_cannot_silently_drop_shards(self):
        farm=self.farm();self.start(farm).wait(10)
        path=Path(self.directory.name)/'manifest.json';manifest=json.loads(path.read_text(encoding='utf-8'))
        manifest['Shards'].pop();path.write_text(json.dumps(manifest),encoding='utf-8')
        with self.assertRaises(BimBridgeError) as error:self.start(farm,element_ids=None)
        self.assertEqual(error.exception.code,'INTEGRITY_ERROR')

    def test_restart_recovers_failed_transient_download_without_resubmitting(self):
        farm=self.farm();farm.interrupt_once=0
        first=self.start(farm,max_shard_retries=0)
        with self.assertRaises(BimBridgeError):first.wait(10)
        self.assertEqual(first.manifest['FailedShards'],1)
        second=self.start(farm).wait(10)
        self.assertEqual(len(farm.jobs),9)
        task_id=next(iter(farm.jobs));self.assertEqual(farm.chunk_reads[task_id,0],1)
        self.assertEqual(farm.downloads[task_id],2)
        self.assertTrue(any(e['Operation']=='ReadResultChunk' and not e['Success']
                            for e in second.profile().data['RpcEvents']))
    def test_expired_task_code_resubmits_only_affected_shard(self):
        farm=self.farm();farm.expire_status_once=0
        export=self.start(farm).wait(10)
        self.assertEqual(len(farm.jobs),10)
        self.assertEqual(export.manifest['CompletedShards'],9)
    def test_retryable_terminal_task_uses_new_task_instead_of_polling_failed_id(self):
        farm=self.farm();farm.fail_first_retryable=True
        export=self.start(farm).wait(10)
        self.assertEqual(len(farm.jobs),10)
        self.assertTrue(export.manifest['Complete'])

    def test_cancel_reconciles_lost_submit_reply_before_cancelling_unknown_task(self):
        farm=self.farm(sdk=.5);farm.lost_submit=True
        export=self.start(farm,count=20,poll_interval=.5)
        deadline=time.monotonic()+3
        while not farm.submit_calls and time.monotonic()<deadline:time.sleep(.005)
        self.assertEqual(export.cancel(),[])
        self.assertFalse(export.manifest['PendingCancellationRequests'])
        self.assertTrue(all(job['State'] in {'CANCELLED','COMPLETED'} for job in farm.jobs.values()))
        self.assertLessEqual(len(farm.jobs),4)

    def test_cancel_includes_locally_failed_shard_whose_remote_task_may_still_run(self):
        farm=self.farm(sdk=.5);farm.status_failure_once=0
        export=self.start(farm,count=10,max_shard_retries=0)
        deadline=time.monotonic()+3
        while not export.manifest['FailedShards'] and time.monotonic()<deadline:time.sleep(.005)
        self.assertEqual(export.manifest['FailedShards'],1)
        task_id=export.manifest['Shards'][0]['TaskId']
        self.assertEqual(export.cancel(),[])
        self.assertEqual(farm.jobs[task_id]['State'],'CANCELLED')

    def test_accepted_but_unacknowledged_failures_cannot_bypass_prefetch_limit(self):
        farm=self.farm(sdk=.5);farm.lost_all_submits=True
        export=self.start(farm,count=100,max_shard_retries=2,task_prefetch=2)
        with self.assertRaises(BimBridgeError):export.wait(5)
        self.assertLessEqual(len(farm.jobs),2)
        self.assertGreater(export.summary['UncertainRemoteShards'],0)
        self.assertTrue(any(s['State']=='PENDING' for s in export.manifest['Shards']))
        farm.lost_all_submits=False
        self.assertEqual(export.cancel(),[])
    def test_execution_prefetch_and_result_backlog_have_separate_bounds(self):
        farm=self.farm(2,sdk=.005,upload=.001,download=.05)
        export=self.start(farm,count=20,task_prefetch=2,result_prefetch=4).wait(15)
        self.assertLessEqual(farm.max_outstanding,2)
        self.assertLessEqual(farm.max_pipeline_outstanding,6)
        self.assertEqual(export.summary['MaxInflightShards'],6)
        self.assertGreater(export.profile().data['SchedulerStallWallMs'].get('RESULT_BACKLOG_FULL',0),0)
    def test_restart_downloads_completed_remote_results_with_zero_online_workers(self):
        farm=self.farm(1,sdk=.005,upload=.005,download=.05)
        first=self.start(farm,count=2,task_prefetch=2)
        deadline=time.monotonic()+3
        while (len(farm.jobs)<2 or any(j['State']!='COMPLETED' for j in farm.jobs.values())) and time.monotonic()<deadline:time.sleep(.005)
        first.close();farm.close();client=farm.client();client.workers=lambda:[]
        resumed=ParallelExport(client,MODEL,self.directory.name,shard_size=1,poll_interval=.003)
        self.exports.append(resumed);resumed.wait(10)
        self.assertTrue(resumed.manifest['Complete']);self.assertEqual(len(farm.jobs),2)

    def test_concurrent_consumer_and_observer_never_race_manifest_serialization(self):
        farm=self.farm(2,sdk=.001,upload=.001,download=.0001)
        export=self.start(farm,count=60,task_prefetch=8)
        stopped=threading.Event();failures=[]
        def observe():
            try:
                while not stopped.wait(.0005):
                    export.manifest;export.summary
            except BaseException as error:failures.append(error)
        observer=threading.Thread(target=observe);observer.start()
        try:
            self.assertEqual(len(list(export.artifacts())),60)
            self.assertFalse(failures)
            self.assertTrue(export.manifest['Complete'])
        finally:stopped.set();observer.join(3)

    def test_unacknowledged_yield_and_local_consumption_have_distinct_states(self):
        export = self.start(self.farm(1), count=2).wait(10)
        first = export.artifacts(completion_order=False)
        second = export.artifacts(completion_order=False)
        artifact = next(first)
        self.assertEqual(next(second).task_id, artifact.task_id)
        first.close()
        self.assertEqual(export.manifest['Shards'][0]['State'], 'READY')
        next(second)
        second.close()
        self.assertEqual(export.manifest['Shards'][0]['State'], 'CONSUMED')
        persisted = json.loads((Path(self.directory.name) / 'manifest.json').read_text(encoding='utf-8'))
        self.assertEqual([shard['State'] for shard in persisted['Shards']], ['READY', 'READY'])
        snapshot = export.manifest
        snapshot['Shards'][0]['Metadata'].clear()
        self.assertTrue(export.manifest['Shards'][0]['Metadata'])
        with patch.object(type(export._session), 'snapshot', side_effect=AssertionError('unexpected full snapshot')):
            self.assertIs(export.wait(), export)
            result = export.summary
            self.assertEqual(result['States']['CONSUMED'], 1)
            self.assertEqual(result['States']['READY'], 1)
            result['States'].clear()
            self.assertEqual(export.summary['States']['CONSUMED'], 1)

    def test_active_consumption_is_written_by_coordinator_once(self):
        from bim_bridge._parallel_storage import ParallelExportStorage
        save = ParallelExportStorage.save_manifest
        monitor = FakeTask.status
        blocked = threading.Event()
        writers = []
        def capture(storage, manifest):
            if manifest['Shards'][0]['State'] == 'CONSUMED':
                writers.append(threading.current_thread().name)
            return save(storage, manifest)
        def pause(task):
            if task.client.farm.jobs[task.id]['index'] == 1:
                blocked.wait(5)
            return monitor(task)

        with patch.object(ParallelExportStorage, 'save_manifest', capture), patch.object(FakeTask, 'status', pause):
            export = self.start(self.farm(2), count=2)
            streams = [export.artifacts(completion_order=False) for _ in range(2)]
            try:
                for stream in streams:
                    next(stream)
                from concurrent.futures import ThreadPoolExecutor
                with ThreadPoolExecutor(2) as readers:
                    advances = [readers.submit(next, stream) for stream in streams]
                    try:
                        with export._changed:
                            self.assertTrue(export._changed.wait_for(lambda: bool(writers), timeout=5))
                        self.assertEqual(writers, ['psimpy-export-scheduler'])
                    finally:
                        blocked.set()
                    for advance in advances:
                        advance.result(5)
                export.wait(10)
                self.assertTrue(all(writer == 'psimpy-export-scheduler' for writer in writers))
            finally:
                blocked.set()
                for stream in streams:
                    stream.close()



    def test_stale_results_cannot_change_new_attempt_or_published_file(self):
        from concurrent.futures import Future
        from dataclasses import replace
        from types import SimpleNamespace
        from bim_bridge._parallel_session import AttemptIdentity

        # Exercise the actual collectors with completed worker futures without
        # letting the scheduler race the deliberately invalid worker message.
        export = self.start(self.farm(1), count=1).wait(10)
        session = export._session
        session.enter_finalizer()
        try:
            shard = session.live_manifest()['Shards'][0]
            path = Path(self.directory.name) / shard['Destination']
            published = path.read_bytes()
            identity = AttemptIdentity.capture(export._run_id, shard)
            for collector, state, stale, result in (
                (export._collect_submits, 'SUBMITTED', replace(identity, request_id='old'), SimpleNamespace(id='old-task')),
                (lambda futures: export._collect_monitors(futures, {}), 'RUNNING',
                 replace(identity, run_id='previous run'), ({'State': 'FAILED'}, None)),
                (export._collect_downloads, 'DOWNLOADING', replace(identity, number=identity.number-1),
                 {'DownloadedBytes': 999}),
            ):
                with self.subTest(state=state):
                    shard['State'] = state
                    future = Future()
                    future.rpc_wall = [0.0]
                    future.set_result(result)
                    pending = {future: stale}
                    before = export.manifest
                    collector(pending)
                    self.assertEqual(pending, {})
                    collector(pending)  # a repeated wake has no result to apply
                    self.assertEqual(export.manifest, before)
                    self.assertEqual(path.read_bytes(), published)
        finally:
            session.leave_finalizer()

    def test_cancelled_or_failed_worker_result_is_applied_at_most_once(self):
        from concurrent.futures import Future
        from bim_bridge._parallel_session import AttemptIdentity

        export = self.start(self.farm(1), count=1).wait(10)
        session = export._session
        session.enter_finalizer()
        try:
            shard = session.live_manifest()['Shards'][0]
            for cancel in (False, True):
                with self.subTest(cancel=cancel):
                    shard['State'] = 'SUBMITTED'
                    future = Future()
                    future.rpc_wall = [0.0]
                    if cancel:
                        self.assertTrue(future.cancel())
                    else:
                        future.set_exception(RuntimeError('worker failure'))
                    pending = {future: AttemptIdentity.capture(export._run_id, shard)}
                    with patch.object(export, '_handle_error', wraps=export._handle_error) as handle, \
                         patch.object(export, '_save'):
                        export._collect_submits(pending)
                        export._collect_submits(pending)
                        handle.assert_called_once()
                    self.assertEqual(shard['State'], 'FAILED')
                    if not cancel:
                        self.assertEqual(shard['Error']['Message'], 'worker failure')
        finally:
            session.leave_finalizer()



    def test_failed_terminal_manifest_write_releases_lease_for_resume(self):
        from bim_bridge._parallel_storage import ParallelExportStorage

        farm = self.farm(1)
        save = ParallelExportStorage.save_manifest
        failure = OSError('terminal manifest write failed')

        def fail_terminal(storage, manifest):
            if manifest['Status'] == 'COMPLETED':
                raise failure
            return save(storage, manifest)

        with patch.object(ParallelExportStorage, 'save_manifest', fail_terminal):
            export = self.start(farm, count=1)
            with self.assertRaises(OSError) as raised:
                export.wait(10)
            self.assertIs(raised.exception, failure)
            export.close()
        self.assertFalse(export.manifest['Complete'])
        previous_task = export.manifest['Shards'][0]['TaskId']
        resumed = self.start(farm, count=1).wait(10)
        self.assertEqual(resumed.manifest['Shards'][0]['TaskId'], previous_task)
        self.assertEqual(len(farm.jobs), 1)

    def test_active_reader_ack_can_race_close_and_cancel(self):
        from concurrent.futures import ThreadPoolExecutor

        monitor = FakeTask.status
        release = threading.Event()
        blocked = threading.Event()

        def pause(task):
            if task.client.farm.jobs[task.id]['index'] == 1:
                blocked.set()
                release.wait(5)
            return monitor(task)

        with patch.object(FakeTask, 'status', pause):
            export = self.start(self.farm(2), count=2)
            stream = export.artifacts(completion_order=False)
            next(stream)
            self.assertTrue(blocked.wait(5))
            with ThreadPoolExecutor(3) as callers:
                acknowledgment = callers.submit(next, stream, None)
                close = callers.submit(export.close)
                cancel = callers.submit(export.cancel)
                try:
                    self.assertTrue(export._cancel.wait(5))
                finally:
                    release.set()
                close.result(5)
                self.assertEqual(cancel.result(5), [])
                with self.assertRaises(BimBridgeError) as raised:
                    acknowledgment.result(5)
                self.assertEqual(raised.exception.code, 'INCOMPLETE_EXPORT')
            self.assertEqual(export.manifest['Status'], 'CANCELLED')
            self.assertEqual(export.manifest['Shards'][0]['State'], 'CONSUMED')



    def test_rpc_ingress_preserves_bounded_failure_history_and_snapshot_isolation(self):
        from bim_bridge._parallel_session import ParallelSession

        session = ParallelSession()
        session.initialize({'Shards': []})
        for sequence in range(180):
            session.record_rpc({'Sequence': sequence, 'Success': False})
        for sequence in range(180, 2600):
            session.record_rpc({'Sequence': sequence, 'Success': True})
        expected = list(range(52, 180)) + list(range(552, 2600))
        snapshot = session.snapshot()
        self.assertEqual([event['Sequence'] for event in snapshot['RpcEvents']], expected)
        snapshot['RpcEvents'][0]['Sequence'] = -1
        self.assertEqual([event['Sequence'] for event in session.checkpoint_events(final=True)], expected)



    def test_concurrent_cancellations_share_one_finalizer(self):
        from concurrent.futures import ThreadPoolExecutor

        farm = self.farm(1, sdk=1)
        export = self.start(farm, count=1)
        with export._changed:
            self.assertTrue(export._changed.wait_for(
                lambda: bool(export.manifest['Shards'][0].get('TaskId')), timeout=5))
        export.close()
        started = threading.Event()
        release = threading.Event()
        calls = []
        original = FakeTask.cancel

        def cancel(task):
            calls.append(task.id)
            started.set()
            if not release.wait(5):
                raise TimeoutError('test did not release cancellation RPC')
            return original(task)

        with patch.object(FakeTask, 'cancel', cancel), ThreadPoolExecutor(2) as callers:
            first = callers.submit(export.cancel)
            try:
                self.assertTrue(started.wait(5))
                second = callers.submit(export.cancel)
                self.assertEqual(export.manifest['PendingCancellations'], calls)
            finally:
                release.set()
            self.assertEqual(first.result(5), [])
            self.assertEqual(second.result(5), [])
        self.assertEqual(len(calls), 1)



    def test_ack_write_failure_stops_reader_and_preserves_ready(self):
        from concurrent.futures import ThreadPoolExecutor
        from bim_bridge._parallel_storage import ParallelExportStorage

        for persistent in (False, True):
            with self.subTest(persistent=persistent), tempfile.TemporaryDirectory() as directory:
                farm = self.farm(2)
                save = ParallelExportStorage.save_manifest
                original = FakeTask.status
                unpause = threading.Event()
                rejected = threading.Event()
                failure = OSError('cannot save CONSUMED')

                def pause(task):
                    if task.client.farm.jobs[task.id]['index'] == 2:
                        unpause.wait(5)
                    return original(task)

                def fail(storage, manifest):
                    if (persistent or not rejected.is_set()) and any(s['State'] == 'CONSUMED' for s in manifest['Shards']):
                        rejected.set()
                        raise failure
                    return save(storage, manifest)

                with patch.object(ParallelExportStorage, 'save_manifest', fail), patch.object(FakeTask, 'status', pause):
                    with ParallelExport(farm.client(), MODEL, directory, element_ids=elements(3), shard_size=1,
                                        model_version_utc=V1, task_prefetch=3, poll_interval=.003) as export:
                        try:
                            with export._changed:
                                self.assertTrue(export._changed.wait_for(
                                    lambda: export.manifest['CompletedShards'] == 2, timeout=5))
                            stream = export.artifacts()
                            first = next(stream)
                            with ThreadPoolExecutor(1) as reader:
                                advance = reader.submit(next, stream)
                                try:
                                    with self.assertRaises(OSError) as raised:
                                        advance.result(5)
                                    self.assertIs(raised.exception, failure)
                                finally:
                                    unpause.set()
                            with self.assertRaises(OSError) as stopped:
                                export.wait(5)
                            self.assertIs(stopped.exception, failure)
                            manifest = json.loads((Path(directory) / 'manifest.json').read_text(encoding='utf-8'))
                            self.assertEqual(next(s['State'] for s in manifest['Shards'] if s['TaskId'] == first.task_id), 'READY')
                        finally:
                            unpause.set()

    def test_ack_waiters_share_failed_checkpoint(self):
        from concurrent.futures import Future, ThreadPoolExecutor
        from bim_bridge._parallel_session import ParallelSession

        session = ParallelSession()
        session.initialize({'Shards': [{'State': 'READY'}]})
        both = threading.Barrier(3)
        failure = OSError('shared ACK failed')

        class SharedAck(Future):
            def result(self, timeout=None):
                both.wait(5)
                return super().result(timeout)

        def fail():
            raise failure

        with patch('bim_bridge._parallel_session.Future', SharedAck), ThreadPoolExecutor(2) as readers:
            results = [readers.submit(session.acknowledge_consumed, 0) for _ in range(2)]
            both.wait(5)
            with self.assertRaises(OSError) as raised:
                session.persist_consumption(fail)
            self.assertIs(raised.exception, failure)
            for result in results:
                self.assertIs(result.exception(5), failure)
        session.close_consumption()
        session.acknowledge_consumed(0)
        self.assertEqual(session.snapshot()['Shards'][0]['State'], 'CONSUMED')
        self.assertEqual(session.live_manifest()['Shards'][0]['State'], 'READY')

    def test_checkpoint_write_errors_escape_rpc_retry_and_resume(self):
        from bim_bridge._parallel_storage import ParallelExportStorage

        for state, submit_count, downloads in (('SUBMITTED', 0, 0), ('QUEUED', 1, 0),
                ('COMPLETED_REMOTE', 1, 0), ('DOWNLOADING', 1, 0), ('READY', 1, 1)):
            with self.subTest(state=state), tempfile.TemporaryDirectory() as directory:
                farm = self.farm(1)
                save = ParallelExportStorage.save_manifest
                failure = OSError(state)
                failed = []

                def fail(storage, manifest):
                    if not failed and manifest['Shards'][0]['State'] == state:
                        failed.append(True)
                        raise failure
                    return save(storage, manifest)

                args = dict(shard_size=1, model_version_utc=V1, poll_interval=.003)
                with patch.object(ParallelExportStorage, 'save_manifest', fail):
                    with ParallelExport(farm.client(), MODEL, directory, element_ids=elements(1), **args) as first:
                        with self.assertRaises(OSError) as raised:
                            first.wait(5)
                        self.assertIs(raised.exception, failure)
                        shard = first.manifest['Shards'][0]
                        self.assertNotEqual(shard['State'], 'FAILED')
                        self.assertEqual(shard['RetryCount'], 0)
                        self.assertEqual(farm.submit_calls, submit_count)
                        self.assertEqual(sum(farm.downloads.values()), downloads)
                with ParallelExport(farm.client(), MODEL, directory, **args) as resumed:
                    resumed.wait(5)
                    self.assertEqual(len(farm.jobs), 1)
                    self.assertEqual(sum(farm.downloads.values()), 1)
                    self.assertEqual(resumed.manifest['Shards'][0]['ClientRequestId'], shard['ClientRequestId'])

    def test_cancel_checkpoints_reconciled_task_before_delete(self):
        from bim_bridge._parallel_storage import ParallelExportStorage

        farm = self.farm(1, sdk=3)
        farm.lost_all_submits = True
        accepted = threading.Event()
        submit = Client.submit
        save = ParallelExportStorage.save_manifest
        cancel = FakeTask.cancel
        failure = OSError('cannot save reconciled task')
        deletes = []

        def signal(client, *args, **kwargs):
            try:
                return submit(client, *args, **kwargs)
            finally:
                accepted.set()

        def fail(storage, manifest):
            if manifest['Status'] == 'CANCELLED' and manifest['Shards'][0].get('TaskId'):
                raise failure
            return save(storage, manifest)

        def inspect(task):
            manifest = json.loads((Path(self.directory.name) / 'manifest.json').read_text(encoding='utf-8'))
            deletes.append(task.id)
            self.assertEqual(manifest['Shards'][0]['TaskId'], task.id)
            self.assertEqual(manifest['Shards'][0]['ClientRequestId'], request)
            self.assertIn(task.id, manifest['PendingCancellations'])
            return cancel(task)

        with patch.object(Client, 'submit', signal):
            export = self.start(farm, count=1, poll_interval=.1)
            self.assertTrue(accepted.wait(5))
            export.close()
        request = export.manifest['Shards'][0]['ClientRequestId']
        farm.lost_all_submits = False
        with patch.object(FakeTask, 'cancel', inspect):
            with patch.object(ParallelExportStorage, 'save_manifest', fail):
                with self.assertRaises(OSError) as raised:
                    export.cancel()
                self.assertIs(raised.exception, failure)
                self.assertEqual(deletes, [])
            with self.start(farm, count=1) as resumed:
                self.assertEqual(resumed.cancel(), [])
        self.assertEqual(deletes, [farm.requests[request]])

    def test_rpc_totals_survive_history_overflow(self):
        from bim_bridge._parallel_session import ParallelSession

        record = ParallelSession.record_rpc
        def saturate(session, event):
            record(session, event)
            if event['Operation'] in {'SubmitTask', 'GetTaskStatus', 'GetResultMetadata'}:
                for index in range(2200):
                    record(session, dict(event, Operation='GetResultChunk', Success=index % 2 == 0))

        with patch.object(ParallelSession, 'record_rpc', saturate):
            export = self.start(self.farm(1), count=1).wait(10)
        manifest = export.manifest
        shard = manifest['Shards'][0]
        self.assertGreater(shard['SubmitWallMs'], 0)
        self.assertGreater(shard['MonitoringRpcWallMs'], 0)
        self.assertLessEqual(len(manifest['RpcEvents']), 2048 + 128)
        self.assertFalse(any(row['Operation'] in {'SubmitTask', 'GetTaskStatus', 'GetResultMetadata'}
                             for row in manifest['RpcEvents']))



    def test_shutdown_error_still_closes_other_pools_and_clients(self):
        from concurrent.futures import ThreadPoolExecutor
        from bim_bridge._parallel_operations import ParallelExportOperations

        shutdown = ThreadPoolExecutor.shutdown
        close = ParallelExportOperations.close
        seen = []
        failure = RuntimeError('injected submit shutdown error')

        def observe(pool, *args, **kwargs):
            name = pool._thread_name_prefix
            if name == 'psimpy-submit' and name not in seen:
                seen.append(name)
                raise failure
            seen.append(name)
            return shutdown(pool, *args, **kwargs)

        def observe_close(operations):
            seen.append('clients')
            return close(operations)

        with patch.object(ThreadPoolExecutor, 'shutdown', observe), patch.object(
                ParallelExportOperations, 'close', observe_close):
            export = self.start(self.farm(1), count=1)
            with self.assertRaises(RuntimeError) as stopped:
                export.wait(5)
            self.assertIs(stopped.exception, failure)
        self.assertEqual(seen, ['psimpy-download', 'psimpy-submit', 'psimpy-submit', 'psimpy-monitor', 'clients'])
        self.assertTrue(export._storage.owner.stream.closed)



    def test_mounted_filesystem_without_advisory_locks_uses_real_host_local_owner_lock(self):
        from bim_bridge.parallel import _SessionLock
        acquire=_SessionLock._acquire
        def mounted(stream):
            if str(stream.name).endswith('.session.lock'):
                raise OSError(errno.ENOSYS,'advisory locks unsupported')
            return acquire(stream)
        with patch.object(_SessionLock,'_acquire',new=staticmethod(mounted)):
            owner=_SessionLock(Path(self.directory.name))
            try:
                self.assertTrue(owner.local_fallback)
                with self.assertRaises(BimBridgeError) as error:_SessionLock(Path(self.directory.name))
                self.assertEqual(error.exception.code,'EXPORT_IN_USE')
            finally:owner.close()
            restarted=_SessionLock(Path(self.directory.name));restarted.close()

    def test_owned_shard_publish_uses_atomic_replace_without_hard_link_fallback(self):
        farm=self.farm()
        with patch('bim_bridge._files.os.link',side_effect=OSError(errno.ENOTSUP,'no hard links')) as link:
            self.start(farm,count=4).wait(10)
            link.assert_not_called()

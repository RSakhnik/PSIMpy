"""Bounded shard submission, monitoring and durable binary artifact downloads."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import copy
from functools import partial
from pathlib import Path
import threading
import time
import uuid

from ._parallel_operations import ParallelExportOperations
from ._parallel_session import AttemptIdentity as _AttemptIdentity
from ._parallel_session import ParallelSession as _ParallelSession
from ._transport_identity import parallel_identity
from ._parallel_storage import ParallelExportStorage, _SessionLock
from .errors import BimBridgeError, TaskTimeout, TaskFailed
from .exports import ExportArtifact
from .types import guid, utc

READY = {'READY', 'CONSUMED'}
REMOTE = {'SUBMITTED', 'QUEUED', 'RUNNING', 'DELIVERING', 'COMPLETED_REMOTE', 'DOWNLOADING'}
DELIVERY = {'DELIVERING', 'COMPLETED_REMOTE', 'DOWNLOADING'}
EXPIRED = {'TASK_NOT_FOUND', 'RESULT_EXPIRED', 'TRANSFER_EXPIRED', 'TASK_EXPIRED', 'EXPIRED', 'UPLOAD_NOT_FOUND'}
WORKER_CAPABILITIES = {'export-spatial', 'spatial-binary-v2'}
MANAGER_CAPABILITIES = {'artifact-upload-v2', 'artifact-chunk-download-v2'}


def eligible_workers(client, model_key):
    workers = client.workers()
    if isinstance(workers, dict):
        workers = workers.get('Workers', [])
    # Match Manager pull scheduling exactly: resolver capability is not a model key.
    return [w for w in workers if str(w.get('State', '')).upper() not in {'OFFLINE', 'UNREGISTERED'}
            and WORKER_CAPABILITIES.issubset(w.get('Capabilities', []))
            and model_key in [str(k).lower() for k in w.get('AvailableModelKeys', [])]]


def _pin(client, model_key):
    context = client.get_model_context(target_model_key=model_key)
    candidates = [m for m in context.get('Models', [])
                  if str(m.get('ModelKey', m.get('ModelId', ''))).lower() == model_key
                  or model_key in [str(p).lower() for p in m.get('ModelPartIds', [])]]
    if len(candidates) != 1:
        raise BimBridgeError('SNAPSHOT_UNAVAILABLE', 'Нельзя однозначно определить snapshot; задайте model_version_utc')
    version = candidates[0].get('DataVersionUtc') or candidates[0].get('VersionUtc')
    if not version:
        raise BimBridgeError('SNAPSHOT_UNAVAILABLE', 'Model context не содержит snapshot')
    return utc(version)


class ParallelExport:
    """A logical export; background scheduling continues while artifacts are consumed.

    Use as a context manager, or call wait()/close(). Final artifacts are retained.
    artifacts(completion_order=False) provides deterministic source-shard ordering.
    """
    def __init__(self, client, model_key, destination, *, element_ids=None, model_version_utc=None,
                 include_descendants=True, include_meshes=False, include_normals=False,
                 include_indices=True, include_edge_indices=False, shard_size=1000,
                 task_prefetch=None, result_prefetch=None, download_workers=2, max_shard_retries=2,
                 max_output_bytes=64*1024**3, max_source_elements=10000000, poll_interval=None):
        for name, value, minimum, maximum in (
                ('shard_size', shard_size, 1, 1000), ('download_workers', download_workers, 1, 4),
                ('max_shard_retries', max_shard_retries, 0, 20), ('max_output_bytes', max_output_bytes, 1, 2**63-1),
                ('max_source_elements', max_source_elements, 1, 100000000)):
            if type(value) is not int or not minimum <= value <= maximum:
                raise ValueError(f'{name}: требуется целое от {minimum} до {maximum}')
        if task_prefetch is not None and (type(task_prefetch) is not int or not 1 <= task_prefetch <= 128):
            raise ValueError('task_prefetch: требуется целое 1–128')
        if result_prefetch is not None and (type(result_prefetch) is not int or not 1 <= result_prefetch <= 128):
            raise ValueError('result_prefetch: требуется целое 1–128')
        self._result_prefetch = max(2, 2*download_workers) if result_prefetch is None else result_prefetch
        self.client = client; self.directory = Path(destination).resolve()
        self._storage = ParallelExportStorage(self.directory)
        self._session = _ParallelSession()
        self._lock = self._session.lock
        self._changed = self._session.changed
        self._cancel = threading.Event(); self._stop = threading.Event(); self._done = self._session.done
        self._exception = None; self._thread = None
        self._interval = client.poll_interval if poll_interval is None else poll_interval
        if self._interval <= 0:
            self._storage.close(); raise ValueError('poll_interval должен быть положительным')
        self._download_workers = download_workers; self._max_retries = max_shard_retries
        self._max_source_elements = max_source_elements
        self._output_limit = max_output_bytes; self._started = time.monotonic(); self._ended = None
        self._last_save_ns = 0
        self._scheduler_wait_ms = 0.0
        self._run_id = str(uuid.uuid4())
        self._operations = ParallelExportOperations(client, self._run_id, self._session.record_rpc)
        self._stall_ms = {}
        self._wake = self._session.wake
        try:
            model_key = guid(model_key)
        except BaseException:
            self._storage.close(); raise
        options = dict(IncludeDescendants=bool(include_descendants), IncludeMeshes=bool(include_meshes),
                       IncludeNormals=bool(include_normals), IncludeIndices=bool(include_indices),
                       IncludeEdgeIndices=bool(include_edge_indices))
        try:
            source = parallel_identity(client._http)
            resuming = self._storage.has_manifest()
            if resuming:
                m = self._storage.read_manifest()
                self._session.initialize(m)
                if (m.get('FormatVersion') != 1 or m.get('ModelKey') != model_key or m.get('Options') != options
                        or m.get('SourceIdentity') != source or m.get('ShardSize') != shard_size
                        or (model_version_utc is not None and m['ModelVersionUtc'] != utc(model_version_utc))):
                    raise BimBridgeError('EXPORT_CONFLICT', 'Каталог принадлежит другому export')
                if element_ids is not None:
                    self._storage.check_elements(element_ids, m['Shards'], shard_size, self._max_source_elements)
            else:
                if element_ids is None:
                    raise ValueError('Новый parallel export требует explicit element_ids')
                pin_started = time.perf_counter_ns()
                version = utc(model_version_utc) if model_version_utc is not None else _pin(client, model_key)
                pin_wall_ms = ((time.perf_counter_ns() - pin_started) / 1e6
                               if model_version_utc is None else None)
                m = dict(FormatVersion=1, ExportSessionId=str(uuid.uuid4()), SourceIdentity=source,
                                      ModelKey=model_key, ModelVersionUtc=version, Options=options, ShardSize=shard_size,
                                      Shards=[], Complete=False, TotalWall=0, Status='PREPARING',
                                      SnapshotPinWallMs=pin_wall_ms)
                self._session.initialize(m)
                preparation_started = time.perf_counter_ns()
                for selection in self._storage.write_selections(element_ids, shard_size, self._max_source_elements):
                    m['Shards'].append(dict(
                        selection, ClientRequestId=str(uuid.uuid4()), TaskId=None, State='PENDING',
                        RetryCount=0, Metadata=None, WorkerInstanceId=None))
                m['ShardCount'] = len(m['Shards'])
                m['SelectionShardingWallMs'] = (time.perf_counter_ns() - preparation_started) / 1e6
            self._storage.validate_manifest(m, states=READY | REMOTE | {'PENDING', 'FAILED'},
                                            max_source_elements=self._max_source_elements)
            self._prior_wall = m.get('TotalWall', 0)
            self._scheduler_wait_ms = m.get('SchedulerWaitWallMs', 0.0)
            self._stall_ms = m.get('SchedulerStallWallMs', {})
            if m.get('Status') == 'CANCELLED' and not m.get('Complete'):
                if not self._pending_cancellation_shards():
                    raise BimBridgeError('EXPORT_CANCELLED', 'Export отменён; для новой выгрузки нужен новый каталог')
                # An explicit cancel() can finish recovery. No scheduler or capability probes.
                self._eligible = m.get('EligibleWorkers', 0)
                self._prefetch = m.get('TaskPrefetch', 2)
                self._ended = self._started
                self._cancel.set()
                self._storage.claim(self._run_id)
                self._save()
                self._storage.release()
                self._session.finish_coordinator()
                return
            # Verify local immutable artifacts before consulting the network.
            for shard in m['Shards']:
                shard.pop('_ReplacementBytes', None)
                path = self._storage.path(shard['Destination'])
                cached_valid = self._storage.reusable_artifact(path, shard.get('Metadata'))
                error = shard.get('Error') or {}
                if not cached_valid and shard['State'] == 'FAILED' and (error.get('Retryable') or error.get('Code') in EXPIRED):
                    if error.get('RemoteTerminal') or error.get('Code') in EXPIRED:
                        self._new_attempt(shard)
                    else:
                        shard['RetryCount'] += 1
                        shard['State'] = 'COMPLETED_REMOTE' if shard.get('Metadata') else ('QUEUED' if shard.get('TaskId') else 'SUBMITTED')
                    shard.pop('Error', None)
                # RetryCount is cumulative; each explicit restart has a fresh
                # bounded automatic retry budget, without losing history.
                shard['RunRetryBase'] = shard['RetryCount']
                if cached_valid:
                    self._storage.validate_artifact(path, shard['Metadata'], m['ModelVersionUtc'])
                    shard['State'] = 'READY'
                elif shard['State'] in READY:
                    shard['State'] = 'COMPLETED_REMOTE' if shard.get('TaskId') else 'PENDING'
                elif shard['State'] == 'DOWNLOADING':
                    shard['State'] = 'COMPLETED_REMOTE'
            pending = any(s['State'] not in READY for s in m['Shards'])
            if pending:
                if not MANAGER_CAPABILITIES.issubset(client.health().get('Capabilities', [])):
                    raise BimBridgeError('CAPABILITY_NOT_AVAILABLE', 'Manager требует artifact-upload-v2 и artifact-chunk-download-v2')
                self._eligible = len(eligible_workers(client, model_key))
                if not self._eligible and not (resuming and any(s.get('TaskId') for s in m['Shards'])):
                    raise BimBridgeError('CAPABILITY_NOT_AVAILABLE', 'Нет eligible export-spatial/spatial-binary-v2 workers для модели')
            else:
                self._eligible = 0
            self._prefetch = task_prefetch if task_prefetch is not None else min(128, max(2, 2*self._eligible))
            m.update(Status='RUNNING', TaskPrefetch=self._prefetch,
                                  DownloadConcurrency=download_workers, EligibleWorkers=self._eligible, ResultPrefetch=self._result_prefetch,
                                  WriterLockScope=self._storage.lock_scope)
            # Written under the OS lock before the run becomes visible as writable.
            # A resume preserves ExportSessionId but always has a new owner generation.
            self._storage.claim(self._run_id)
            self._save()
            self._thread = threading.Thread(target=self._run, name='psimpy-export-scheduler', daemon=True)
            self._session.leave_initialization()
            self._thread.start()
        except BaseException:
            self._storage.close()
            raise

    def _save(self):
        with self._lock:
            m = self._session.live_manifest()
            shards = m['Shards']
            m['CompletedShards'] = sum(s['State'] in READY for s in shards)
            m['FailedShards'] = sum(s['State'] == 'FAILED' for s in shards)
            m['Complete'] = all(s['State'] in READY for s in shards)
            m['TotalWall'] = getattr(self, '_prior_wall', 0) + (self._ended or time.monotonic())-self._started
            m['SchedulerWaitWallMs'] = self._scheduler_wait_ms
            # Large success logs are published at stop/completion. During a run,
            # keep the atomic checkpoint small while retaining failed attempts.
            m['RpcEvents'] = self._session.checkpoint_events(self._ended is not None)
            m['SchedulerStallWallMs'] = self._stall_ms
            if m['Status'] == 'CANCELLED':
                pending = self._pending_cancellation_shards()
                m['PendingCancellations'] = [s['TaskId'] for s in pending if s.get('TaskId')]
                m['PendingCancellationRequests'] = [
                    s['ClientRequestId'] for s in pending if not s.get('TaskId')]
            self._storage.save_manifest(m)
            self._last_save_ns = time.perf_counter_ns()
            self._changed.notify_all()

    def _prepare_submit(self, shard):
        elements = self._storage.read_selection(shard['Selection'], shard['ElementIdentity'])
        m = self._session.live_manifest()
        return dict(m['Options'], TargetModelKey=m['ModelKey'],
                    ModelVersionUtc=m['ModelVersionUtc'], ElementIds=elements)

    def _checkpoint_submit(self, shard):
        with self._lock:
            shard.update(State='SUBMITTED', SubmitAttempted=True)
            self._save()

    @staticmethod
    def _new_attempt(shard):
        previous = {key: copy.deepcopy(shard.get(key)) for key in
                    ('TaskId', 'ClientRequestId', 'WorkerInstanceId', 'State', 'Metadata',
                     'ProcessingWallMs', 'QueueWaitMs', 'HashVerificationMs', 'ArtifactPublicationMs',
                    'UploadWallMs', 'UploadRetryCount', 'UploadRetryWaitMs',
                    'SubmitWallMs', 'MonitoringRpcWallMs',
                     'ResumeValidationWallMs', 'ChunkTransferWallMs', 'LocalFinalizeWallMs',
                     'DownloadedBytes', 'ResumedBytes', 'ChunkCalls', 'ManagerServeWallMs',
                     'DownloadAttempts',
                     'SpatialPerformance', 'Diagnostics', 'StatusTimes', 'Error', 'DownloadWallMs', 'ValidationWallMs')}
        for key in ('AssignmentId', 'RemoteAttemptNumber', 'AttemptQueueWaitMs', 'ManagerAttempts',
                    'TaskAcceptanceWallMs', 'AssignmentWallMs', 'ResultPreparationWallMs'):
            previous[key] = copy.deepcopy(shard.get(key))
        if previous['TaskId'] or previous['Error']:
            shard.setdefault('Attempts', []).append(previous)
        for key in ('WorkerInstanceId', 'ProcessingWallMs', 'QueueWaitMs', 'HashVerificationMs',
                    'ArtifactPublicationMs', 'UploadWallMs', 'UploadRetryCount',
                    'UploadRetryWaitMs',
                    'SpatialPerformance', 'Diagnostics', 'StatusTimes',
                    'AssignmentId', 'RemoteAttemptNumber', 'AttemptQueueWaitMs', 'ManagerAttempts',
                    'TaskAcceptanceWallMs', 'AssignmentWallMs', 'ResultPreparationWallMs',
                    'SubmitWallMs', 'MonitoringRpcWallMs', 'DownloadWallMs', 'ValidationWallMs',
                    'ResumeValidationWallMs', 'ChunkTransferWallMs', 'LocalFinalizeWallMs',
                    'DownloadedBytes', 'ResumedBytes', 'ChunkCalls', 'ManagerServeWallMs',
                    'DownloadAttempts', 'Error'):
            shard.pop(key, None)
        shard['RetryCount'] += 1
        shard['AttemptNumber'] = shard.get('AttemptNumber', 0) + 1
        shard.update(TaskId=None, ClientRequestId=str(uuid.uuid4()), State='PENDING', Metadata=None,
                     SubmitAttempted=False, Destination=f"shard-{shard['ShardId']:06d}-attempt-{shard['AttemptNumber']}.bbsp")

    def _handle_error(self, shard, error):
        with self._lock:
            shard.pop('_ReplacementBytes', None)
            budget = shard['RetryCount']-shard.get('RunRetryBase', 0) < self._max_retries
            expired = isinstance(error, BimBridgeError) and error.code in EXPIRED
            remote_retry = isinstance(error, TaskFailed) and error.retryable
            if (expired or remote_retry) and budget:
                # New remote artifact gets a distinct immutable identity/path.
                self._new_attempt(shard)
            elif isinstance(error, BimBridgeError) and error.retryable and budget:
                shard['RetryCount'] += 1
                shard['State'] = 'COMPLETED_REMOTE' if shard.get('Metadata') else ('QUEUED' if shard.get('TaskId') else 'SUBMITTED')
            else:
                shard.update(State='FAILED', Error=dict(Code=getattr(error, 'code', 'CLIENT_ERROR'), Message=str(error),
                    Retryable=bool(getattr(error, 'retryable', False)), RemoteTerminal=isinstance(error, TaskFailed),
                    RemoteUncertain=bool((shard.get('SubmitAttempted') and not shard.get('TaskId')) or
                        (getattr(error, 'retryable', False) and not isinstance(error, TaskFailed) and not shard.get('Metadata')))))
            self._save()

    @staticmethod
    def _has_uncertain_failure(shards):
        return any(s['State'] == 'FAILED' and (s.get('Error') or {}).get('RemoteUncertain') for s in shards)

    def _completed(self, futures, expected_states):
        shards = self._session.live_manifest()['Shards']
        for future, identity in list(futures.items()):
            if not future.done():
                continue
            del futures[future]
            shard = shards[identity.shard_id]
            if shard['State'] in expected_states and identity == _AttemptIdentity.capture(self._run_id, shard):
                yield future, shard

    def _collect_downloads(self, futures):
        for future, shard in self._completed(futures, {'DOWNLOADING'}):
            try:
                timings = future.result()
            except Exception as error:
                with self._lock:
                    timing = getattr(error, 'download_telemetry', {})
                    if timing:
                        shard.setdefault('DownloadAttempts', []).append(dict(timing, Success=False,
                            ErrorCode=getattr(error, 'code', type(error).__name__)))
                        shard.update(timing)
                self._handle_error(shard, error)
                continue
            with self._lock:
                shard.setdefault('DownloadAttempts', []).append(dict(timings, Success=True))
                shard.update(timings)
                shards = self._session.live_manifest()['Shards']
                shard['ReadySequence'] = 1 + max((s.get('ReadySequence', 0) for s in shards), default=0)
                shard['State'] = 'READY'
                shard.pop('_ReplacementBytes', None)
                shard.pop('Error', None)
                self._save()

    def _apply_monitor(self, shard, status, metadata):
        state = str(status.get('State', '')).upper()
        with self._lock:
            changed = shard.get('RemoteState') != state
            shard['RemoteState'] = state
            owner = status.get('WorkerInstanceId', shard.get('WorkerInstanceId'))
            changed |= shard.get('WorkerInstanceId') != owner
            shard['WorkerInstanceId'] = owner
            for field in ('ProcessingWallMs', 'QueueWaitMs', 'HashVerificationMs',
                          'ArtifactPublicationMs', 'UploadWallMs', 'UploadRetryCount',
                          'UploadRetryWaitMs', 'SpatialPerformance', 'Diagnostics',
                          'AssignmentId', 'AttemptQueueWaitMs', 'TaskAcceptanceWallMs',
                          'AssignmentWallMs', 'ResultPreparationWallMs'):
                if field in status:
                    changed |= shard.get(field) != status[field]
                    shard[field] = copy.deepcopy(status[field])
            if status.get('AttemptNumber') is not None:
                changed |= shard.get('RemoteAttemptNumber') != status['AttemptNumber']
                shard['RemoteAttemptNumber'] = status['AttemptNumber']
            if status.get('PriorAttempts') is not None:
                changed |= shard.get('ManagerAttempts') != status['PriorAttempts']
                shard['ManagerAttempts'] = copy.deepcopy(status['PriorAttempts'])
            times = {key: status[key] for key in
                     ('CreatedAtUtc', 'AssignedAtUtc', 'StartedAtUtc', 'PreparedAtUtc', 'CompletedAtUtc')
                     if status.get(key) is not None}
            if times:
                changed |= shard.get('StatusTimes') != times
                shard['StatusTimes'] = times
            if state == 'COMPLETED':
                if str(metadata.get('TaskId', '')).lower() != shard['TaskId']:
                    raise BimBridgeError('INTEGRITY_ERROR', 'Metadata принадлежит другому TaskId')
                shard.update(State='COMPLETED_REMOTE', Metadata=copy.deepcopy(metadata))
                changed = True
            elif state in {'FAILED', 'CANCELLED', 'CANCELED', 'ABANDONED', 'EXPIRED'}:
                error = status.get('TaskError') or {}
                raise TaskFailed(error.get('Code', state), error.get('Message', state),
                                 retryable=bool(error.get('IsRetryable')))
            else:
                next_state = ('DELIVERING' if state in {'RESULT_PREPARED', 'RESULT_UPLOADING'}
                              else 'QUEUED' if state == 'QUEUED' else 'RUNNING')
                changed |= shard['State'] != next_state
                shard['State'] = next_state
            return changed or time.perf_counter_ns() - self._last_save_ns >= 1_000_000_000

    def _submit_timed_rpc(self, pool, operation, *args):
        # One worker owns this accumulator until the Future completes.
        totals = [0.0]
        def record(event):
            totals[0] += event['WallMs']
            self._session.record_rpc(event)
        future = pool.submit(operation, *args, record)
        future.rpc_wall = totals
        future.add_done_callback(lambda _: self._wake.set())
        return future

    def _collect_submits(self, futures):
        for future, shard in self._completed(futures, {'SUBMITTED'}):
            wall_ms = future.rpc_wall[0]
            with self._lock:
                shard['SubmitWallMs'] = shard.get('SubmitWallMs', 0) + wall_ms
            try:
                task = future.result()
            except Exception as error:
                self._handle_error(shard, error)
                continue
            with self._lock:
                shard.update(TaskId=task.id, State='QUEUED')
                self._save()

    def _schedule_submits(self, shards, futures, pool):
        active = sum(s['State'] in {'SUBMITTED', 'QUEUED', 'RUNNING'} for s in shards)
        backlog = sum(s['State'] in DELIVERY for s in shards)
        inflight = sum(s['State'] in REMOTE for s in shards)
        pending = {identity.shard_id for identity in futures.values()}
        # Reconcile durable intents before creating new ones, even when the
        # ordinary intake limit is full or another request is uncertain.
        candidates = [s for s in shards if s['State'] == 'SUBMITTED' and not s.get('TaskId')]
        if not self._has_uncertain_failure(shards):
            candidates += [s for s in shards if s['State'] == 'PENDING']
        for shard in candidates:
            if self._stop.is_set() or self._cancel.is_set():
                return
            if shard['State'] not in {'PENDING', 'SUBMITTED'} or shard.get('TaskId') or shard['ShardId'] in pending:
                continue
            if len(futures) >= self._submit_workers:
                break
            if shard['State'] == 'PENDING':
                if active >= self._prefetch or backlog >= self._result_prefetch or inflight >= self._prefetch+self._result_prefetch:
                    break
            try:
                payload = self._prepare_submit(shard)
            except Exception as error:
                self._handle_error(shard, error)
                continue
            new_intent = shard['State'] == 'PENDING'
            self._checkpoint_submit(shard)
            try:
                future = self._submit_timed_rpc(pool, self._operations.submit, shard['ShardId'],
                                                shard.get('TaskId'), payload, shard['ClientRequestId'],
                                                WORKER_CAPABILITIES)
                futures[future] = _AttemptIdentity.capture(self._run_id, shard)
                pending.add(shard['ShardId'])
                if new_intent:
                    active += 1; inflight += 1
            except Exception as error:
                self._handle_error(shard, error)

    def _collect_monitors(self, futures, next_poll):
        for future, shard in self._completed(futures, {'QUEUED', 'RUNNING', 'DELIVERING'}):
            next_poll[shard['ShardId']] = time.monotonic() + self._interval
            wall_ms = future.rpc_wall[0]
            with self._lock:
                shard['MonitoringRpcWallMs'] = shard.get('MonitoringRpcWallMs', 0) + wall_ms
            with self._lock:
                try:
                    status, metadata = future.result()
                    changed = self._apply_monitor(shard, status, metadata)
                except Exception as error:
                    self._handle_error(shard, error)
                    continue
                if changed:
                    self._save()

    def _schedule_monitors(self, shards, futures, pool, next_poll):
        pending = {identity.shard_id for identity in futures.values()}
        now = time.monotonic()
        for shard in shards:
            if len(futures) >= self._monitor_workers:
                break
            if (shard['ShardId'] in pending or not shard.get('TaskId') or
                    shard['State'] not in {'QUEUED', 'RUNNING', 'DELIVERING'} or
                    now < next_poll.get(shard['ShardId'], 0)):
                continue
            future = self._submit_timed_rpc(pool, self._operations.monitor, shard['ShardId'], shard['TaskId'])
            futures[future] = _AttemptIdentity.capture(self._run_id, shard)

    def _stall_reasons(self, shards, submits, monitors, downloads):
        active = sum(s['State'] in {'SUBMITTED', 'QUEUED', 'RUNNING'} for s in shards)
        backlog = sum(s['State'] in DELIVERY for s in shards)
        inflight = sum(s['State'] in REMOTE for s in shards)
        reasons = set()
        if active >= self._prefetch: reasons.add('TASK_PREFETCH_FULL')
        if backlog >= self._result_prefetch: reasons.add('RESULT_BACKLOG_FULL')
        if inflight >= self._prefetch+self._result_prefetch: reasons.add('TOTAL_INFLIGHT_FULL')
        if submits: reasons.add('SUBMIT_PENDING')
        if monitors: reasons.add('MONITOR_PENDING')
        if downloads: reasons.add('DOWNLOAD_PENDING')
        if not self._eligible: reasons.add('NO_ELIGIBLE_WORKERS_AT_START')
        if not reasons: reasons.add('POLL_WAIT')
        return reasons

    def _schedule_downloads(self, shards, futures, pool):
        pending = {identity.shard_id for identity in futures.values()}
        for shard in shards:
            if (shard['State'] != 'COMPLETED_REMOTE' or shard['ShardId'] in pending
                    or len(futures) >= self._download_workers):
                continue
            # Reserve full lengths for active downloads, independent of
            # concurrent atomic .inprogress -> final renames.
            reserved_shards = [s for s in shards if s['State'] in READY | {'DOWNLOADING'}] + [shard]
            reserved_names = {s['Destination'] for s in reserved_shards}
            reserved = sum(s['Metadata']['TotalLength'] + s.get('_ReplacementBytes', 0)
                           for s in reserved_shards)
            destination = self._storage.path(shard['Destination'])
            replacement = destination.stat().st_size if destination.exists() else 0
            old_bytes = self._storage.untracked_artifact_bytes(reserved_names)
            if reserved + old_bytes + replacement > self._output_limit:
                self._handle_error(shard, BimBridgeError('RESOURCE_LIMIT', 'max_output_bytes превышен'))
                continue
            with self._lock:
                shard['_ReplacementBytes'] = replacement
                shard['State'] = 'DOWNLOADING'
                self._save()
                metadata = copy.deepcopy(shard['Metadata'])
            validate = partial(self._validate_download, destination, metadata, self._session.live_manifest()['ModelVersionUtc'])
            # Only one worker can write this shard's destination at a time.
            # A replacement attempt has a different path, and the lease is held
            # until the download pool has drained, including final publication.
            identity = _AttemptIdentity.capture(self._run_id, shard)
            futures[pool.submit(self._operations.download, identity.shard_id, identity.task_id,
                                destination, self._check_transfer, validate)] = identity
            pending.add(identity.shard_id)

    def _check_transfer(self, received, total):
        if self._stop.is_set() or self._cancel.is_set():
            raise BimBridgeError('CLIENT_CANCELLED', 'Download остановлен; partial сохранён')

    def _validate_download(self, path, metadata, model_version):
        if not self._storage.reusable_artifact(path, metadata):
            raise BimBridgeError('INTEGRITY_ERROR', 'Size/SHA-256 shard не совпал')
        self._storage.validate_artifact(path, metadata, model_version)

    def _run(self):
        self._session.enter_coordinator()
        futures = {}; submits = {}; monitors = {}; next_poll = {}
        self._submit_workers = min(4, self._prefetch)
        self._monitor_workers = min(4, self._prefetch)
        submit_pool = monitor_pool = None
        try:
            submit_pool = ThreadPoolExecutor(max_workers=self._submit_workers, thread_name_prefix='psimpy-submit')
            monitor_pool = ThreadPoolExecutor(max_workers=self._monitor_workers, thread_name_prefix='psimpy-monitor')
            with ThreadPoolExecutor(max_workers=self._download_workers, thread_name_prefix='psimpy-download') as pool:
                while not self._stop.is_set() and not self._cancel.is_set():
                    self._session.persist_consumption(self._save)
                    self._collect_submits(submits)
                    self._collect_monitors(monitors, next_poll)
                    self._collect_downloads(futures)
                    shards = self._session.live_manifest()['Shards']
                    self._schedule_submits(shards, submits, submit_pool)
                    self._schedule_monitors(shards, monitors, monitor_pool, next_poll)
                    self._schedule_downloads(shards, futures, pool)
                    if not futures and not submits and not monitors and (all(s['State'] in READY | {'FAILED'} for s in shards) or
                            (self._has_uncertain_failure(shards) and not any(s['State'] in REMOTE for s in shards))):
                        break
                    wait_started = time.perf_counter_ns()
                    reasons = self._stall_reasons(shards, submits, monitors, futures)
                    self._wake.wait(self._interval)
                    self._wake.clear()
                    with self._lock:
                        elapsed = (time.perf_counter_ns() - wait_started) / 1e6
                        self._scheduler_wait_ms += elapsed
                        for reason in reasons:
                            self._stall_ms[reason] = self._stall_ms.get(reason, 0) + elapsed
        except BaseException as error:
            self._exception = error
        finally:
            try:
                for executor in (submit_pool, monitor_pool):
                    if executor is not None:
                        try:
                            executor.shutdown(wait=True, cancel_futures=True)
                        except BaseException as error:
                            self._exception = self._exception or error
                            # A shutdown interrupted during join may still have live workers.
                            try:
                                executor.shutdown(wait=True, cancel_futures=True)
                            except BaseException:
                                pass
                close_error = self._operations.close()
                self._exception = self._exception or close_error
                with self._lock:
                    self._session.close_consumption()
                    self._session.persist_consumption(self._save)
                    self._ended = time.monotonic()
                    self._session.live_manifest()['Status'] = ('CANCELLED' if self._cancel.is_set() else 'STOPPED' if self._stop.is_set()
                                                else 'FAILED' if self._exception or self._session.live_manifest().get('FailedShards') else 'COMPLETED')
                    self._save()
                    self._storage.save_summary(self.summary)
            except BaseException as error:
                self._exception = self._exception or error
                with self._lock:
                    self._session.live_manifest()['Complete'] = False
            finally:
                with self._changed:
                    try:
                        if not self._cancel.is_set():
                            self._storage.release()
                    except BaseException as error:
                        self._exception = self._exception or error
                    finally:
                        self._session.finish_coordinator(self._exception)

    @property
    def manifest(self):
        return self._session.snapshot()

    def profile(self):
        """Return a portable snapshot, including completed and failed shards."""
        from .profile import ExportProfile
        return ExportProfile(self.manifest)

    @property
    def summary(self):
        elements, totals = self._session.shard_summary()
        wall = self._prior_wall + (self._ended or time.monotonic())-self._started
        return dict(States=totals['States'], SubmittedShards=totals['SubmittedShards'],
                    EligibleWorkers=self._eligible, TaskPrefetch=self._prefetch, DownloadConcurrency=self._download_workers, ResultPrefetch=self._result_prefetch,
                    MaxInflightShards=self._prefetch+self._result_prefetch,
                    UncertainRemoteShards=totals['UncertainRemoteShards'], TotalWall=wall,
                    AggregateElementsPerMin=elements*60/wall if wall else None,
                    WorkerProcessingElementsPerMin=totals['WorkerProcessingElementsPerMin'], SDKActiveElementsPerMin=None,
                    ProcessingRateBasis='sum of worker-reported monotonic operation wall (SDK/encoding/artifact write-finalize), excludes reservation/heartbeat/prepare ack/spool publication/delivery/retry; SDK active unavailable',
                    ArtifactBytes=totals['ArtifactBytes'])

    def wait(self, timeout=None):
        if not self._done.wait(timeout):
            raise TaskTimeout('CLIENT_TIMEOUT', 'Parallel export продолжается; manifest сохранён')
        if self._exception:
            raise self._exception
        if not self._session.complete():
            raise BimBridgeError('INCOMPLETE_EXPORT', 'Parallel export неполный; см. manifest.json')
        return self

    def artifacts(self, *, completion_order=True):
        yielded = set()
        while True:
            with self._changed:
                available = self._session.ready_artifacts(yielded, completion_order)
                done = self._done.is_set()
                if not available and not done:
                    self._changed.wait(self._interval); continue
            for shard in available:
                yielded.add(shard['ShardId'])
                yield ExportArtifact(self._storage.path(shard['Destination']), shard['TaskId'], shard['Metadata'])
                self._session.acknowledge_consumed(shard['ShardId'])
            if done and not available:
                self.wait(); return

    def mesh_duplication(self):
        """Measure repeated mesh buffer bytes without rewriting artifacts or caching geometry.

        Artifact-local mesh identities remain scoped to each shard. This diagnostic
        only estimates buffer bytes avoidable with an optional cross-shard dedup.
        """
        import sqlite3
        import tempfile
        self.wait()
        total = duplicate = definitions = 0
        with tempfile.TemporaryDirectory(prefix='psimpy-duplication-') as directory:
            with closing(sqlite3.connect(str(Path(directory)/'meshes.sqlite'))) as index:
                index.execute('PRAGMA cache_size=-2048')
                index.execute('CREATE TABLE meshes(key TEXT PRIMARY KEY) WITHOUT ROWID')
                for shard in self.manifest['Shards']:
                    repeated = False
                    reader = ExportArtifact(self._storage.path(shard['Destination']), shard['TaskId'], shard['Metadata']).spatial()
                    for frame, section in reader.frames():
                        if frame['Type'] == 'mesh-begin':
                            definitions += 1
                            repeated = index.execute('INSERT OR IGNORE INTO meshes VALUES(?)', (frame['MeshDefinitionKey'],)).rowcount == 0
                        elif section is not None:
                            size = frame['Count']*4; total += size
                            if repeated:
                                duplicate += size
                unique = index.execute('SELECT COUNT(*) FROM meshes').fetchone()[0]
        return dict(MeshDefinitions=definitions, UniqueMeshDefinitions=unique, TotalMeshBufferBytes=total,
                    RepeatedMeshBufferBytes=duplicate, RepeatedBufferFraction=duplicate/total if total else 0,
                    ArtifactBytes=self.summary['ArtifactBytes'])

    def iter_sources(self, *, completion_order=True):
        for artifact in self.artifacts(completion_order=completion_order):
            current = None
            for frame, section in artifact.spatial().frames():
                if frame['Type'] == 'source-begin':
                    current = dict(Source=frame['Element'], Artifact=artifact)
                elif frame['Type'] == 'source-end':
                    current['Result'] = frame
                    yield current; current = None

    def _pending_cancellation_shards(self):
        return [
            shard for shard in self._session.live_manifest()['Shards']
            if shard.get('CancelAcknowledged') is not True and shard['State'] not in READY
            and (shard.get('TaskId') or shard.get('SubmitAttempted'))
        ]

    def cancel(self):
        """Cancel unfinished tasks and return unresolved cancellation identities."""
        with self._session.cancellation_turn():
            return self._cancel_export()

    def _cancel_export(self):
        self._cancel.set()
        self._wake.set()
        # Stop submitter first: no task can be accepted after cancellation scan.
        if self._thread:
            self._thread.join()
        try:
            self._storage.reacquire(self._run_id)
            self._session.enter_finalizer()
        except BaseException:
            self._storage.close()
            raise
        try:
            with self._lock:
                self._session.live_manifest()['Status'] = 'CANCELLED'
                self._save()  # Persist the complete cancellation intent before any remote effect.
                pending = self._pending_cancellation_shards()
            for shard in pending:
                unknown_submit = not shard.get('TaskId') and shard.get('SubmitAttempted')
                if unknown_submit:
                    payload = self._prepare_submit(shard)
                    self._checkpoint_submit(shard)
                    started = time.perf_counter_ns()
                    try:
                        task = self._operations.reconcile_submit(
                            payload, shard['ClientRequestId'], WORKER_CAPABILITIES)
                    except Exception as error:
                        with self._lock:
                            shard['CancelAcknowledged'] = False
                            shard['CancelError'] = dict(Code=getattr(error, 'code', 'CLIENT_ERROR'), Message=str(error))
                    else:
                        with self._lock:
                            shard.update(TaskId=task.id, State='QUEUED')
                    with self._lock:
                        shard['SubmitWallMs'] = shard.get('SubmitWallMs', 0) + (time.perf_counter_ns()-started)/1e6
                        self._save()  # Persist a reconciled TaskId before DELETE.
                if shard.get('TaskId') and shard['State'] not in READY:
                    try:
                        response = self._operations.cancel(shard['TaskId'])
                        state = str(response.get('State', '')).upper() if isinstance(response, dict) else ''
                        if (not isinstance(response, dict)
                                or response.get('Error')
                                or str(response.get('TaskId', '')).lower() != shard['TaskId']
                                or state not in {'CANCELLED', 'COMPLETED', 'FAILED', 'EXPIRED'}):
                            raise BimBridgeError(
                                'CANCEL_PENDING' if state == 'CANCEL_REQUESTED' else 'INVALID_RESPONSE',
                                'Manager не подтвердил терминальное состояние задания')
                        with self._lock:
                            shard['CancelAcknowledged'] = True
                            shard.pop('CancelError', None)
                    except BimBridgeError as error:
                        with self._lock:
                            shard['CancelAcknowledged'] = False
                            shard['CancelError'] = dict(Code=error.code, Message=str(error))
                self._save()  # Commit each observed outcome; a lost ACK stays pending.
            self._storage.save_summary(self.summary)
        finally:
            try:
                self._session.leave_finalizer()
            finally:
                self._storage.release()
        m = self.manifest
        return m['PendingCancellations'] + ['request:'+request for request in m['PendingCancellationRequests']]

    def close(self):
        """Suspend local pipeline without cancelling durable remote tasks."""
        self._stop.set()
        self._wake.set()
        if self._thread:
            self._thread.join()

    def __enter__(self):
        return self

    def __exit__(self, *error):
        self.close()


def export_spatial_parallel(client, model_key, destination, **options):
    return ParallelExport(client, model_key, destination, **options)

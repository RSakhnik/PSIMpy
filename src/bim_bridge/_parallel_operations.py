"""Transport execution for parallel export. Each pool thread reuses its own client."""

import threading
import time

from ._rpc_telemetry import RpcObservation


class ParallelExportOperations:
    def __init__(self, client, run_id, record):
        self._base = client
        self._run_id = run_id
        self._record = record
        self._lock = threading.Lock()
        self._rpc_local = threading.local()
        self._download_local = threading.local()
        self._rpc_clients = []
        self._download_clients = []

    def _client(self, local, clients):
        client = getattr(local, 'client', None)
        if client is None:
            fork = getattr(self._base, '_parallel_fork', None)
            client = fork() if fork else self._base
            local.client = client
            if client is not self._base:
                with self._lock:
                    clients.append(client)
        return client

    @staticmethod
    def _submit(client, payload, request_id, capabilities):
        return client.submit('export-spatial', payload, target_model_key=payload['TargetModelKey'],
            required_capabilities=sorted(capabilities), preferred_worker_instance_id=None,
            client_request_id=request_id, can_retry=True, max_attempts=3)

    def reconcile_submit(self, payload, request_id, capabilities):
        return self._submit(self._base, payload, request_id, capabilities)

    def cancel(self, task_id):
        return self._base.task(task_id).cancel()

    def submit(self, shard_id, task_id, payload, request_id, capabilities, record):
        with self._observe('SubmitTask', shard_id, task_id, record) as observation:
            client = self._client(self._rpc_local, self._rpc_clients)
            observation.bind(getattr(client, '_http', None))
            result = self._submit(client, payload, request_id, capabilities)
            observation.fields['TaskId'] = result.id
            return result

    def _observe(self, operation, shard_id, task_id, record):
        return RpcObservation(operation, record, monotonic=True,
                              ShardId=shard_id, TaskId=task_id,
                              RunId=self._run_id, TransportType=None)

    def _monitor_call(self, operation, shard_id, task_id, record):
        with self._observe(operation, shard_id, task_id, record) as observation:
            client = self._client(self._rpc_local, self._rpc_clients)
            observation.bind(getattr(client, '_http', None))
            task = client.task(task_id)
            return task.status() if operation == 'GetTaskStatus' else task.metadata()

    def monitor(self, shard_id, task_id, record):
        status = self._monitor_call('GetTaskStatus', shard_id, task_id, record)
        metadata = (self._monitor_call('GetResultMetadata', shard_id, task_id, record)
                    if str(status.get('State', '')).upper() == 'COMPLETED' else None)
        return status, metadata

    def download(self, shard_id, task_id, path, progress, validate):
        started = time.perf_counter_ns()
        transfer = {}
        def rpc_event(event):
            event.update(ShardId=shard_id, RunId=self._run_id)
            self._record(event)
        transfer['RpcEventSink'] = rpc_event
        try:
            client = self._client(self._download_local, self._download_clients)
            client.task(task_id).download(path, overwrite=True, resume=True, progress=progress,
                                          telemetry=transfer)
            download_ms = (time.perf_counter_ns()-started)/1e6
            validation_started = time.perf_counter_ns()
            validate()
            transfer.pop('RpcEventSink', None)
            return dict(DownloadWallMs=download_ms,
                        ValidationWallMs=(time.perf_counter_ns()-validation_started)/1e6,
                        **transfer)
        except Exception as error:
            transfer.pop('RpcEventSink', None)
            transfer['DownloadWallMs'] = (time.perf_counter_ns()-started)/1e6
            try: error.download_telemetry = transfer
            except AttributeError: pass  # An unusual exception must keep its original type and code.
            raise

    def close(self):
        """Close forked clients after all pools have shut down."""
        first_error = None
        for clients in (self._rpc_clients, self._download_clients):
            for client in clients:
                try:
                    client.close()
                except BaseException as error:
                    if first_error is None:
                        first_error = error
        return first_error

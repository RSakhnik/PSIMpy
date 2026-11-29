"""In-memory state and handoff for one parallel export session."""

from collections import deque
from concurrent.futures import Future
from contextlib import contextmanager
import copy
from dataclasses import dataclass
import threading


class ParallelSession:
    def __init__(self):
        self.lock = threading.RLock()
        self.changed = threading.Condition(self.lock)
        self.wake = threading.Event()
        self.done = threading.Event()
        self._owner = threading.get_ident()
        self._manifest = None
        self._accept_consumed = True
        self._cancelling = False
        self._consumption_requests = {}
        self._local_consumed = set()
        self._incoming_rpc = deque(maxlen=2048)
        self._incoming_failures = deque(maxlen=128)
        self._rpc_events = []
        self._rpc_failures = []

    def require_owner(self):
        if self._owner != threading.get_ident():
            raise RuntimeError('Parallel export live state belongs to another thread')

    def initialize(self, manifest):
        self.require_owner()
        self._manifest = manifest
        self._rpc_events = manifest.get('RpcEvents', [])[-2048:]
        self._rpc_failures = [event for event in self._rpc_events if not event.get('Success')][-128:]

    def live_manifest(self):
        self.require_owner()
        return self._manifest

    def close_consumption(self):
        self.require_owner()
        self._accept_consumed = False

    def ready_artifacts(self, yielded, completion_order):
        # Caller owns the condition while reading readiness and completion.
        shards = self._manifest['Shards']
        if completion_order:
            available = sorted(
                (shard for shard in shards if shard['ShardId'] not in yielded
                 and shard['State'] in {'READY', 'CONSUMED'}),
                key=lambda shard: shard.get('ReadySequence', shard['ShardId']))
        else:
            pending = next((shard for shard in shards if shard['ShardId'] not in yielded), None)
            available = [pending] if pending and pending['State'] in {'READY', 'CONSUMED'} else []
        return copy.deepcopy(available)

    def checkpoint_events(self, final):
        self.drain_rpc()
        tail = self._rpc_events if final else self._rpc_events[-16:]
        return self._rpc_failures + [event for event in tail if event not in self._rpc_failures]

    def leave_initialization(self):
        with self.changed:
            self.require_owner()
            self._owner = None

    def enter_coordinator(self):
        with self.changed:
            if self._owner is not None or self.done.is_set():
                raise RuntimeError('Parallel export coordinator cannot claim live state')
            self._owner = threading.get_ident()

    def finish_coordinator(self, error=None):
        with self.changed:
            self.require_owner()
            if self._consumption_requests:
                for request in self._consumption_requests.values():
                    request.set_exception(error or RuntimeError("Coordinator stopped before ACK"))
                self._consumption_requests.clear()
            self._accept_consumed = False
            self._owner = None
            self.done.set()
            self.changed.notify_all()

    @contextmanager
    def cancellation_turn(self):
        with self.changed:
            self.changed.wait_for(lambda: not self._cancelling)
            self._cancelling = True
        try:
            yield
        finally:
            with self.changed:
                self._cancelling = False
                self.changed.notify_all()

    def enter_finalizer(self):
        with self.changed:
            if not self.done.is_set() or self._owner is not None:
                raise RuntimeError('Parallel export coordinator still owns live state')
            self._owner = threading.get_ident()

    def leave_finalizer(self):
        with self.changed:
            self.require_owner()
            self._owner = None

    def record_rpc(self, event):
        with self.lock:
            self._incoming_rpc.append(event)
            if not event.get('Success'):
                self._incoming_failures.append(event)

    def drain_rpc(self):
        with self.lock:
            self.require_owner()
            if not self._incoming_rpc:
                return
            self._rpc_events.extend(self._incoming_rpc)
            self._rpc_failures.extend(self._incoming_failures)
            del self._rpc_events[:-2048]
            del self._rpc_failures[:-128]
            self._incoming_rpc.clear()
            self._incoming_failures.clear()

    def persist_consumption(self, save):
        with self.changed:
            self.require_owner()
            requests = self._consumption_requests
            if not requests:
                return
            shards = self._manifest['Shards']
            for shard_id in requests:
                shards[shard_id]['State'] = 'CONSUMED'
            try:
                save()
            except BaseException as error:
                for shard_id, request in requests.items():
                    shards[shard_id]['State'] = 'READY'
                    request.set_exception(error)
                raise
            else:
                for request in requests.values():
                    request.set_result(None)
            finally:
                requests.clear()

    def acknowledge_consumed(self, shard_id):
        with self.changed:
            if self._manifest['Shards'][shard_id]['State'] == 'CONSUMED':
                return
            if not self._accept_consumed:
                self._local_consumed.add(shard_id)
                return
            request = self._consumption_requests.get(shard_id)
            if request is None:
                request = self._consumption_requests[shard_id] = Future()
                self.wake.set()
        request.result()

    def complete(self):
        with self.lock:
            return self._manifest['Complete']

    def shard_summary(self):
        with self.lock:
            shards = self._manifest['Shards']
            counts = dict.fromkeys(('SUBMITTED', 'QUEUED', 'RUNNING', 'DELIVERING',
                'COMPLETED_REMOTE', 'DOWNLOADING', 'READY', 'CONSUMED', 'FAILED'), 0)
            ready = []
            for shard in shards:
                state = 'CONSUMED' if shard['ShardId'] in self._local_consumed else shard['State']
                if state in counts:
                    counts[state] += 1
                if state in {'READY', 'CONSUMED'}:
                    ready.append(shard)
            elements = sum(shard['ElementCount'] for shard in ready)
            duration = (sum(shard['ProcessingWallMs'] for shard in ready)
                        if all(shard.get('ProcessingWallMs') is not None for shard in ready) else 0)
            return elements, dict(
                States=counts,
                SubmittedShards=sum(bool(shard.get('TaskId')) for shard in shards),
                UncertainRemoteShards=sum(bool((shard.get('Error') or {}).get('RemoteUncertain')) for shard in shards),
                WorkerProcessingElementsPerMin=elements*60000/duration if duration > 0 else None,
                ArtifactBytes=sum((shard.get('Metadata') or {}).get('TotalLength', 0) for shard in ready))

    def snapshot(self):
        with self.lock:
            events = (self._rpc_events + list(self._incoming_rpc))[-2048:]
            failures = (self._rpc_failures + list(self._incoming_failures))[-128:]
            result = dict(self._manifest, RpcEvents=failures + [event for event in events if event not in failures])
            result = copy.deepcopy(result)
            for shard_id in self._local_consumed:
                result['Shards'][shard_id]['State'] = 'CONSUMED'
            return result


@dataclass(frozen=True, slots=True)
class AttemptIdentity:
    run_id: str
    shard_id: int
    request_id: str
    number: int
    task_id: str | None

    @classmethod
    def capture(cls, run_id, shard):
        return cls(run_id, shard['ShardId'], shard['ClientRequestId'],
                   shard.get('AttemptNumber', 0), shard.get('TaskId'))

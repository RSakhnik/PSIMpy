"""Collect RPC attempts in the observing call's execution context."""

from contextvars import ContextVar
from datetime import datetime, timezone
import logging
from time import perf_counter_ns


_observers = ContextVar("rpc_observers", default=())
_logger = logging.getLogger(__name__)


def notify_observer(callback, event):
    if callback:
        try:
            callback(event)
        except Exception as error:
            # Observer errors must not enter the transport's retry classifier.
            # Handler messages can contain arbitrary data, including secrets.
            _logger.warning("RPC telemetry callback failed (%s)", type(error).__name__)


def record_attempt(transport, event):
    for owner, recorder in reversed(_observers.get()):
        if owner is transport:
            if recorder is not None:
                recorder(dict(event))
            return
    recorder = getattr(transport, "telemetry", None)
    if recorder:
        notify_observer(recorder, dict(event))


class RpcObservation:
    def __init__(self, operation, sink, *, monotonic=False, **fields):
        self.fields = dict(Operation=operation, **fields)
        self._sink = sink
        self._monotonic = monotonic
        self._attempts = []
        self._token = None
        self._bound = False

    def __enter__(self):
        if self._sink is not None:
            self._started = perf_counter_ns()
            self._start_time = datetime.now(timezone.utc).isoformat()
        return self

    def bind(self, transport):
        if self._bound:
            raise RuntimeError("An RPC observation can only bind once")
        self._bound = True
        self.fields["TransportType"] = type(transport).__name__
        if transport is not None:
            recorder = self._attempts.append if self._sink is not None else None
            self._token = _observers.set((*_observers.get(), (transport, recorder)))

    def __exit__(self, exc_type, error, traceback):
        if self._token is not None:
            _observers.reset(self._token)
        if self._sink is None:
            return
        end = perf_counter_ns()
        attempts = [dict(attempt) for attempt in self._attempts]
        if self._monotonic:
            self.fields["StartMonotonicNs"] = self._started
        notify_observer(self._sink, dict(
            self.fields,
            StartTime=self._start_time,
            EndTime=datetime.now(timezone.utc).isoformat(),
            WallMs=(end - self._started) / 1e6,
            AttemptCount=len(attempts) or 1,
            RetryCount=max(0, len(attempts) - 1),
            RetryWaitMs=sum(attempt.get("RetryWaitMs", 0) for attempt in attempts),
            Success=error is None,
            ErrorCode=getattr(error, "code", type(error).__name__) if error is not None else None,
            Attempts=attempts,
        ))

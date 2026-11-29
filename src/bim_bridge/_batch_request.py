"""Snapshot pinning and execution shared by bulk, paging and spatial requests."""
import warnings

from .errors import BimBridgeError, IncompleteResult
from .types import utc


def _run(client, checkpoints, operation, payload, model_key, options):
    if checkpoints is not None and checkpoints.client is not client:
        raise ValueError("Checkpoints принадлежит другому клиенту")
    runner = checkpoints.run if checkpoints else client.run
    return runner(operation, payload, target_model_key=model_key, **options)

def _checked(result):
    if result.get('FailedElementIds') or result.get('ElementErrors') or result.get('Warnings'):
        raise IncompleteResult("Ответ содержит пропуски или предупреждения. Подробности: exception.result", result)
    return result


class ExportSnapshot:
    """Share one instance between search, properties and relations in an export."""
    def __init__(self, model_version_utc=None):
        self.version = utc(model_version_utc) if model_version_utc else None
        self.verified = False
        self._warned = False

    def payload(self, payload):
        return dict(payload, ModelVersionUtc=self.version) if self.version else payload

    def accept(self, result):
        version = result.get('ModelVersionUtc')
        if not version:
            self.verified = False
            result['SnapshotVerified'] = False
            if not self._warned:
                warnings.warn('Worker did not report ModelVersionUtc; snapshot consistency is unverified.', RuntimeWarning, stacklevel=3)
                self._warned = True
            if self.version:
                raise IncompleteResult('Worker did not confirm the requested snapshot', result)
            return result
        version = utc(version)
        if self.version and version != self.version:
            raise BimBridgeError('MODEL_CHANGED', 'Export snapshot changed; restart the export', retryable=True)
        self.version, self.verified = version, True
        result['SnapshotVerified'] = True
        return result

# Preserve the public import and serialized class identity.
ExportSnapshot.__module__ = 'bim_bridge.bulk'


def _export_snapshot(snapshot, version):
    snapshot = snapshot or ExportSnapshot(version)
    if version:
        snapshot.accept({'ModelVersionUtc': version})
    return snapshot

"""Transport-owned encoding of the legacy persisted source identities."""

import hashlib
import json


def _sha256(text):
    return hashlib.sha256(text.encode()).hexdigest()


def checkpoint_identity(transport, path=""):
    # HTTP resume includes the request path; checkpoint and Pilot resume do not.
    return _sha256(transport.base_url + path + "\0" + transport._token)


def spatial_identity(transport):
    return _sha256(json.dumps([transport.base_url, transport._token],
                              sort_keys=True, ensure_ascii=False))


def parallel_identity(transport):
    return _sha256(json.dumps([transport.base_url, transport._token],
                              sort_keys=True, separators=(",", ":")))


def artifact_identity(transport, operation, payload, options):
    return _sha256(json.dumps([transport.base_url, transport._token, operation, payload, options],
                              sort_keys=True))


def _resumable_identity(transport, parameters, *, ensure_ascii):
    # Paging and relation walking have historically accepted clients with no transport.
    source = (getattr(transport, "base_url", None),
              _sha256(str(getattr(transport, "_token", ""))) if transport is not None else None)
    return _sha256(json.dumps([source, *parameters], sort_keys=True,
                              ensure_ascii=ensure_ascii, default=str))


def paging_identity(transport, *parameters):
    return _resumable_identity(transport, parameters, ensure_ascii=False)


def relations_identity(transport, *parameters, intermediate=False):
    return _resumable_identity(transport, parameters, ensure_ascii=not intermediate)


def redact(transport, message):
    return str(message).replace(transport._token, "[REDACTED]")

"""Publish a complete search from its durable, deduplicated ID ledger."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3

from ._files import _atomic_json, _file_sha256
from ._owner_lock import _SessionLock
from ._paging import _iterate_search, _ledger_path
from .bulk import _write_jsonl
from .errors import IncompleteResult
from .types import utc


def export_search(client, model_key, part_ids=None, *, conditions=(),
                  logical_operator='And', directory, model_version_utc=None,
                  page_size=10000, max_pages=10000, max_restarts=2):
    """Resume a verified paged search and return the path to its complete JSONL.

    Use a dedicated local directory and call again with the same query to
    resume. The page and restart budgets are cumulative and may be increased.
    """
    if any(type(value) is not int or value < 1 for value in (page_size, max_pages)):
        raise ValueError('page_size and max_pages must be positive integers')
    if type(max_restarts) is not int or max_restarts < 0:
        raise ValueError('max_restarts must be a non-negative integer')
    pinned_version = utc(model_version_utc)
    directory = Path(directory).resolve()
    directory.mkdir(parents=True, exist_ok=True)
    state_path = directory / 'search.json'
    result_path = directory / 'ids.jsonl'

    with closing(_SessionLock(directory, allow_local_fallback=False)):
        if result_path.exists() and not state_path.exists():
            raise FileExistsError(result_path)
        try:
            for _ in _iterate_search(client, model_key, part_ids, conditions=conditions,
                    logical_operator=logical_operator, page_size=page_size, state_path=state_path,
                    max_pages=max_pages, max_restarts=max_restarts, options={}, export=True,
                    pinned_version=pinned_version):
                raise RuntimeError('Search export unexpectedly yielded an uncommitted row')
            state = json.loads(state_path.read_text(encoding='utf-8'))
            with closing(sqlite3.connect(_ledger_path(state_path).as_uri() + '?mode=ro', uri=True)) as ledger:
                _publish_result(ledger, state, state_path, result_path)
        except sqlite3.DatabaseError as error:
            code = getattr(error, 'sqlite_errorcode', 0) & 255
            # Exception result codes are available on Python 3.11 and later.
            if code in (getattr(sqlite3, 'SQLITE_CORRUPT', 11),
                        getattr(sqlite3, 'SQLITE_NOTADB', 26)):
                raise IncompleteResult('Search export ledger is corrupt; use a new directory') from error
            raise
    return result_path


def _publish_result(ledger, state, state_path, result_path):
    if not state['Complete']:
        raise IncompleteResult('Search export is incomplete')
    if ledger.execute('PRAGMA quick_check').fetchall() != [('ok',)]:
        raise IncompleteResult('Search export ledger failed integrity check')
    checksum = state.get('ResultSha256')
    if checksum and result_path.is_file() and _file_sha256(result_path) == checksum:
        return
    version = utc(state['ModelVersionUtc'])
    keys = ledger.execute('SELECT part, element FROM ids ORDER BY part, element')
    rows = (dict(ModelPartId=part, ElementId=element, ModelVersionUtc=version,
                 SnapshotVerified=True) for part, element in keys)

    def validate(temporary):
        digest = _file_sha256(temporary)
        if checksum and checksum != digest:
            raise IncompleteResult('Search export ledger no longer reproduces the published result')
        state['ResultSha256'] = digest

    _write_jsonl(rows, result_path, overwrite=True, before_publish=validate, newline='\n')
    _atomic_json(state_path, state)

"""Negotiated opaque-cursor iteration; regexp partitioning remains legacy only."""
import json
from pathlib import Path
import sqlite3
from ._transport_identity import paging_identity
from ._batch_request import _checked, _export_snapshot, _run
from ._files import _atomic_json
from .errors import BimBridgeError, IncompleteResult
from .types import Condition, guid, utc


def iter_search_pages(client, model_key, part_ids=None, *, conditions=(), logical_operator='And',
                      page_size=10000, cursor=None, cursor_worker_instance_id=None,
                      checkpoints=None, snapshot=None, model_version_utc=None,max_pages=10000, **options):
    model_key=guid(model_key)
    if type(page_size) is not int or page_size<=0 or type(max_pages) is not int or max_pages<=0:
        raise ValueError('page_size и max_pages должны быть положительными целыми')
    supports=getattr(client,'supports',None)
    if supports is None or not supports('paged-search-v2',model_key=model_key):
        raise BimBridgeError('CAPABILITY_NOT_AVAILABLE','Worker не поддерживает paged-search-v2')
    snapshot=_export_snapshot(snapshot,model_version_utc)
    payload={'TargetModelKey':model_key,'Conditions':[c.payload() if isinstance(c,Condition) else c for c in conditions],
             'LogicalOperator':logical_operator,'PageSize':page_size}
    if part_ids is not None:payload['TargetModelPartIds']=[guid(p) for p in part_ids]
    seen=set()
    for _ in range(max_pages):
        request=snapshot.payload(dict(payload,Cursor=cursor))
        submit=dict(options,required_capabilities=['paged-search-v2'])
        if cursor_worker_instance_id:submit['preferred_worker_instance_id']=cursor_worker_instance_id
        result=snapshot.accept(_checked(_run(client,checkpoints,'search-elements',request,model_key,submit)))
        if not result.get('ModelVersionUtc'):
            raise IncompleteResult('Страница не подтвердила снимок',result)
        elements=result.get('Elements')
        if not isinstance(elements,list) or len(elements)>page_size or type(result.get('HasMore')) is not bool:
            raise BimBridgeError('INVALID_RESPONSE','Некорректная страница поиска')
        if payload.get('TargetModelPartIds') and any(guid(e['ModelPartId']) not in payload['TargetModelPartIds'] for e in elements):
            raise IncompleteResult('Страница содержит элементы чужой части',result)
        more=result['HasMore'];next_cursor=result.get('NextCursor')
        if more and (not isinstance(next_cursor,str) or not next_cursor or next_cursor==cursor or next_cursor in seen or not elements):
            raise BimBridgeError('INVALID_CURSOR','Worker вернул неполноценное или циклическое продолжение')
        if not more and next_cursor:
            raise BimBridgeError('INVALID_CURSOR','Последняя страница содержит NextCursor')
        if more and not result.get('CursorWorkerInstanceId'):
            raise BimBridgeError('INVALID_CURSOR','Страница не указала worker для продолжения')
        yield result
        if not more:return
        seen.add(next_cursor);cursor=next_cursor;cursor_worker_instance_id=result['CursorWorkerInstanceId']
    raise IncompleteResult('Достигнут max_pages, выгрузка не завершена')


def iter_search_complete(client, model_key, part_ids=None, *, conditions=(),
                         logical_operator='And', page_size=10000, state_path,
                         max_pages=10000, max_restarts=2, **options):
    """Resume a paged search, replaying from page one when a cursor expires.

    The SQLite ID ledger is durable. A row may be replayed after interruption
    between yielding it and recording acknowledgement on the next iteration.
    """
    yield from _iterate_search(client, model_key, part_ids, conditions=conditions,
        logical_operator=logical_operator, page_size=page_size, state_path=state_path,
        max_pages=max_pages, max_restarts=max_restarts, options=options)


def _iterate_search(client, model_key, part_ids, *, conditions, logical_operator,
                    page_size, state_path, max_pages, max_restarts, options,
                    export=False, pinned_version=None):
    if max_restarts < 0 or max_pages <= 0:
        raise ValueError('Invalid search budgets')
    model_key = guid(model_key)
    parts = None if part_ids is None else [guid(p) for p in part_ids]
    filters = [c.payload() if isinstance(c, Condition) else c for c in conditions]
    transport = getattr(client, '_http', None)
    identity = paging_identity(transport, model_key, parts, filters, logical_operator, page_size, options)
    if export:
        source_type = type(transport if transport is not None else client)
        identity = paging_identity(transport, 'search-export-v1', identity,
                                   source_type.__module__, source_type.__qualname__, pinned_version)
    path = Path(state_path)
    ledger_path = _ledger_path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        try:
            state = json.loads(path.read_text(encoding='utf-8'))
        except ValueError as error:
            if export:
                raise IncompleteResult('Invalid search export state; use a new directory') from error
            raise
        if export and not isinstance(state, dict):
            raise IncompleteResult('Invalid search export state; use a new directory')
        if state.get('Identity') != identity:
            raise ValueError('Search state belongs to different parameters')
        if export:
            _validate_export_state(state, pinned_version)
    else:
        if export and ledger_path.exists():
            raise IncompleteResult('Search export state is missing; use a new directory')
        state = {'Identity': identity, 'ModelVersionUtc': pinned_version, 'Cursor': None,
                 'CursorWorkerInstanceId': None, 'PendingCursor': None,
                 'Pages': 0, 'Restarts': 0, 'ReprocessedElements': 0,
                 'Complete': False, 'Status': 'running'}
        if export:
            state.update(ExportFormat=1, ResultCount=0)
        _atomic_json(path, state)
    has_progress = state['Pages'] or state.get('Pending') or (export and state['Complete'])
    if has_progress and not ledger_path.exists():
        raise IncompleteResult('Search ID ledger is missing; start a new search', state)
    database = sqlite3.connect(ledger_path)
    journal = getattr(getattr(client, '_http', None), 'journal', None)
    def emit(kind, **fields):
        if journal:
            journal(dict(OperationId=identity, Operation='search-elements', EventType=kind,
                         ModelKey=model_key, ModelVersionUtc=state['ModelVersionUtc'],
                         PageIndex=state['Pages'], **fields))
    try:
        if export and has_progress:
            stored = database.execute('SELECT name FROM sqlite_master WHERE type=?', ('table',)).fetchall()
            if not {('ids',), ('metadata',)}.issubset(stored):
                raise IncompleteResult('Search export ledger is missing a required table')
            stored = database.execute('SELECT identity FROM metadata').fetchall()
            if stored != [(identity,)]:
                raise IncompleteResult('Search export ledger identity is missing or incorrect')
        database.execute('CREATE TABLE IF NOT EXISTS ids (part TEXT NOT NULL, element TEXT NOT NULL, '
                         'PRIMARY KEY (part, element))')
        database.execute('CREATE TABLE IF NOT EXISTS metadata (identity TEXT NOT NULL)')
        stored = database.execute('SELECT identity FROM metadata').fetchone()
        if stored and stored[0] != identity:
            raise ValueError('Search ID ledger belongs to different parameters')
        if not stored:
            database.execute('INSERT INTO metadata VALUES (?)', (identity,))
            database.commit()
        if export:
            actual = database.execute('SELECT count(*) FROM ids').fetchone()[0]
            if actual < state['ResultCount'] or (not state.get('Pending') and actual != state['ResultCount']):
                raise IncompleteResult('Search export ledger does not match recorded progress')
        if state['Complete']:
            return
        state['Status'] = 'running'
        _atomic_json(path, state)
        while state['Pages'] < max_pages:
            cursor = state['Cursor']
            try:
                pages = iter_search_pages(client, model_key, parts, conditions=filters,
                    logical_operator=logical_operator, page_size=page_size, cursor=cursor,
                    cursor_worker_instance_id=state['CursorWorkerInstanceId'],
                    model_version_utc=state['ModelVersionUtc'], max_pages=1, **options)
                page = next(pages)
            except BimBridgeError as error:
                recoverable = (error.code == 'CURSOR_EXPIRED' and bool(cursor)) or error.code in (
                    'TRANSPORT_TIMEOUT', 'LEASE_EXPIRED')
                if not recoverable:
                    raise
                emit('cursor_expired' if error.code == 'CURSOR_EXPIRED' else 'transport_recovery',
                     Success=False, ErrorCode=error.code,
                     RecoveryReason='cursor_expired' if error.code == 'CURSOR_EXPIRED' else 'worker_failure',
                     RecoveryStrategy='restart_from_beginning',
                     RetryCount=state['Restarts'])
                if state['Restarts'] >= max_restarts:
                    raise IncompleteResult('Search restart budget exhausted', state) from error
                state.update(Cursor=None, PreviousWorkerInstanceId=state.get('CursorWorkerInstanceId'),
                             CursorWorkerInstanceId=None, Restarts=state['Restarts']+1)
                _atomic_json(path, state)
                continue
            # Worker sets Truncated=HasMore on valid intermediate pages.
            if export and not page['HasMore'] and page.get('Truncated'):
                raise IncompleteResult('Terminal search export page is truncated', page)
            if export and 'Count' in page and (type(page['Count']) is not int
                    or page['Count'] != len(page['Elements'])):
                raise IncompleteResult('Search export page count does not match Elements', page)
            if export and 'ModelKey' in page and guid(page['ModelKey']) != model_key:
                raise IncompleteResult('Search export page belongs to another model', page)
            version = page['ModelVersionUtc']
            if state['ModelVersionUtc'] and utc(version) != utc(state['ModelVersionUtc']):
                emit('model_changed', Success=False, ErrorCode='MODEL_CHANGED')
                raise BimBridgeError('MODEL_CHANGED', 'Model version changed during search')
            previous_worker = state.get('CursorWorkerInstanceId') or state.get('PreviousWorkerInstanceId')
            current_worker = page.get('CursorWorkerInstanceId')
            if previous_worker and current_worker and previous_worker != current_worker:
                emit('worker_changed', Success=None, WorkerInstanceId=current_worker,
                     RecoveryReason='worker_changed')
            state.pop('PreviousWorkerInstanceId', None)
            state['ModelVersionUtc'] = version
            keys = []
            local = set()
            for element in page['Elements']:
                try:
                    key = (guid(element['ModelPartId']), guid(element['ElementId']))
                except (KeyError, TypeError, ValueError) as error:
                    raise IncompleteResult('Search page contains an invalid composite ID', page) from error
                if key in local:
                    raise IncompleteResult('Search page contains duplicate IDs', page)
                local.add(key)
                keys.append(key)
            replay = state.get('PendingCursor') == cursor and state.get('Pending', False)
            if state['Restarts'] == 0 and not replay and any(
                    database.execute('SELECT 1 FROM ids WHERE part=? AND element=?', key).fetchone()
                    for key in keys):
                raise IncompleteResult('Search pages overlap', page)
            state.update(PendingCursor=cursor, Pending=True)
            _atomic_json(path, state)
            if export:
                inserted = database.total_changes
                with database:
                    database.executemany('INSERT OR IGNORE INTO ids VALUES (?, ?)', keys)
                reprocessed_page = len(keys) - (database.total_changes - inserted)
            else:
                reprocessed_page = 0
                for element, key in zip(page['Elements'], keys):
                    if database.execute('SELECT 1 FROM ids WHERE part=? AND element=?', key).fetchone():
                        reprocessed_page += 1
                        continue
                    yield dict(element, ModelVersionUtc=version, SnapshotVerified=True)
                    database.execute('INSERT OR IGNORE INTO ids VALUES (?, ?)', key)
                    database.commit()
            state.update(Pages=state['Pages']+1,
                         ReprocessedElements=state.get('ReprocessedElements', 0)+reprocessed_page,
                         Cursor=page.get('NextCursor'),
                         CursorWorkerInstanceId=page.get('CursorWorkerInstanceId') if page['HasMore'] else None,
                         Pending=False, Complete=not page['HasMore'],
                         Status='completed' if not page['HasMore'] else 'running')
            if export:
                state['ResultCount'] = actual = actual + len(keys) - reprocessed_page
            _atomic_json(path, state)
            if state['Complete']:
                emit('completed', Success=True, Status='completed',
                     ReprocessedElements=state['ReprocessedElements'])
                return
        raise IncompleteResult('Search page budget exhausted', state)
    except (GeneratorExit, KeyboardInterrupt):
        state['Status'] = 'interrupted'
        _atomic_json(path, state)
        raise
    except IncompleteResult as error:
        state['Status'] = ('budget_exhausted' if 'budget' in error.message.lower()
                           else 'error')
        _atomic_json(path, state)
        emit('incomplete', Success=False, Status=state['Status'], ErrorCode=error.code)
        raise
    except BimBridgeError as error:
        state['Status'] = 'model_changed' if error.code == 'MODEL_CHANGED' else 'error'
        state['ErrorCode'] = error.code
        _atomic_json(path, state)
        emit('error', Success=False, Status=state['Status'], ErrorCode=error.code)
        raise
    finally:
        database.close()


def _ledger_path(path):
    return Path(str(path) + '.ids.sqlite')


def _validate_export_state(state, pinned_version):
    try:
        if (state['ExportFormat'] != 1 or type(state['Complete']) is not bool
                or any(type(state[key]) is not int or state[key] < 0
                       for key in ('Pages', 'Restarts', 'ReprocessedElements', 'ResultCount'))):
            raise ValueError()
        if state['Cursor'] is not None and not isinstance(state['Cursor'], str):
            raise ValueError()
        version = utc(state['ModelVersionUtc'])
        if pinned_version and pinned_version != version:
            raise ValueError()
        if state['Complete'] and (not state['Pages'] or not version or state['Cursor']
                or state.get('Pending')):
            raise ValueError()
    except (KeyError, TypeError, ValueError) as error:
        raise IncompleteResult('Invalid search export state; use a new directory') from error

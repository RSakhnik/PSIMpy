import importlib
import json
from contextlib import closing, contextmanager
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import bim_bridge
from bim_bridge import BimBridgeError, Condition, IncompleteResult, export_search
from spatial_support import MODEL, PART, V1, V2, elements
from test_paging import PageClient as PagingFixture


paging = importlib.import_module('bim_bridge._paging')
publication = importlib.import_module('bim_bridge.search_export')


class PageClient(PagingFixture):
    def run(self, *args, **kwargs):
        page = super().run(*args, **kwargs)
        page.setdefault('Truncated', page['HasMore'])
        return page


def pairs(rows):
    return {(row['ModelPartId'], row['ElementId']) for row in rows}


def offline(*args, **kwargs):
    raise AssertionError('Completed export contacted the server')


class SearchExportTests(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.directory = Path(scratch.name)
        self.output = self.directory / 'ids.jsonl'
        self.state = self.directory / 'search.json'
        self.ledger = self.directory / 'search.json.ids.sqlite'

    def run_export(self, client=None, **options):
        return export_search(client or PageClient(), options.pop('model_key', MODEL),
                             options.pop('part_ids', [PART]), directory=self.directory,
                             page_size=2, **options)

    def assert_output(self, expected=None):
        if expected is None:
            expected = elements(5)
        rows = [json.loads(line) for line in self.output.read_text(encoding='utf-8').splitlines()]
        self.assertEqual(pairs(rows), pairs(expected))
        self.assertEqual(len(rows), len(pairs(rows)))
        self.assertTrue(all(row['ModelVersionUtc'] == V1 and row['SnapshotVerified'] for row in rows))

    def assert_ledger(self, expected):
        with closing(sqlite3.connect(self.ledger)) as ledger, ledger:
            self.assertEqual(set(ledger.execute('SELECT part, element FROM ids')), pairs(expected))

    def test_public_export_snapshot(self):
        expected = json.loads(Path(__file__).with_name('public_exports.json').read_text(encoding='utf-8'))
        self.assertEqual(sorted(bim_bridge.__all__), expected)

    def test_success_and_empty(self):  # R01–R02
        self.assertEqual(self.run_export(), self.output)
        self.assert_output()
        with tempfile.TemporaryDirectory() as directory:
            empty = PageClient()
            empty.transform = lambda row: dict(row, Elements=[], HasMore=False, NextCursor=None)
            path = export_search(empty, MODEL, [PART], directory=directory)
            self.assertEqual(path.read_bytes(), b'')

    def test_recover_before_and_after_page_commit(self):  # R03–R07
        for event, expected in [('initial', 0), ('pending', 0), ('commit', 2),
                                ('between_pages', 2), ('terminal_commit', 5)]:
            with self.subTest(event=event), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                state_path = root / 'search.json'
                output = root / 'ids.jsonl'
                original = paging._atomic_json

                def interrupt(path, state):
                    if event == 'initial' and state['Pages'] == 0:
                        raise OSError(event)
                    if event == 'pending' and state.get('Pending'):
                        original(path, state)
                        raise OSError(event)
                    if event == 'commit' and state['Pages'] == 1:
                        raise OSError(event)
                    if event == 'between_pages' and state['Pages'] == 1:
                        original(path, state)
                        raise OSError(event)
                    if event == 'terminal_commit' and state['Complete']:
                        raise OSError(event)
                    original(path, state)

                with patch.object(paging, '_atomic_json', side_effect=interrupt):
                    with self.assertRaisesRegex(OSError, event):
                        export_search(PageClient(), MODEL, [PART], directory=root, page_size=2)
                self.assertFalse(output.exists())
                if expected or state_path.exists():
                    with closing(sqlite3.connect(root / 'search.json.ids.sqlite')) as ledger:
                        self.assertEqual(set(ledger.execute('SELECT part, element FROM ids')),
                                         pairs(elements(expected)))
                export_search(PageClient(), MODEL, [PART], directory=root, page_size=2)
                rows = [json.loads(line) for line in output.read_text(encoding='utf-8').splitlines()]
                self.assertEqual(pairs(rows), pairs(elements(5)))
                self.assertEqual(len(rows), 5)

    def test_database_write_failure_rolls_back_page(self):  # R08
        client = PageClient()
        original = client.run

        def inject(*args, **kwargs):
            with closing(sqlite3.connect(self.ledger)) as ledger, ledger:
                ledger.execute("""CREATE TRIGGER reject_second BEFORE INSERT ON ids
                    WHEN (SELECT count(*) FROM ids)=1
                    BEGIN SELECT RAISE(FAIL, 'test write failure'); END""")
            return original(*args, **kwargs)

        client.run = inject
        with self.assertRaisesRegex(sqlite3.IntegrityError, 'test write failure'):
            self.run_export(client)
        self.assert_ledger([])
        self.assertFalse(self.output.exists())
        with closing(sqlite3.connect(self.ledger)) as ledger, ledger:
            ledger.execute('DROP TRIGGER reject_second')
        self.run_export()
        self.assert_output()

    def test_publication_failure_then_offline_rebuild(self):  # R09
        with patch('bim_bridge.bulk.publish', side_effect=OSError('publish')):
            with self.assertRaisesRegex(OSError, 'publish'):
                self.run_export()
        self.assert_ledger(elements(5))
        self.assertFalse(self.output.exists())
        self.assertTrue(json.loads(self.state.read_text())['Complete'])
        self.assertFalse(list(self.directory.glob('.bim-jsonl-*')))
        client = PageClient()
        client.run = offline
        self.run_export(client)
        self.assert_output()

    def test_temporary_output_write_failure_then_offline_rebuild(self):  # C07
        class BadStream:
            def write(self, line):
                raise OSError('output write')

        @contextmanager
        def faulty_file(*args, **kwargs):
            with os.fdopen(*args, **kwargs):
                yield BadStream()

        with patch('bim_bridge.bulk.os', wraps=os) as files:
            files.fdopen.side_effect = faulty_file
            with self.assertRaisesRegex(OSError, 'output write'):
                self.run_export()
        self.assert_ledger(elements(5))
        self.assertFalse(self.output.exists())
        self.assertFalse(list(self.directory.glob('.bim-jsonl-*')))
        client = PageClient()
        client.run = offline
        self.run_export(client)
        self.assert_output()

    def test_repeat_process_exit_after_page_commit(self):  # R10–R11
        code = """
import os, sys
from test_search_export import paging, PageClient, export_search, MODEL, PART
original = paging._atomic_json
def crash(path, state):
    if state['Pages'] == int(sys.argv[2]) and not state.get('Pending'):
        os._exit(79)
    original(path, state)
paging._atomic_json = crash
export_search(PageClient(), MODEL, [PART], directory=sys.argv[1], page_size=2)
"""
        for page in [1, 2]:
            child = subprocess.run([sys.executable, '-c', code, str(self.directory), str(page)],
                                   check=False, timeout=30)
            self.assertEqual(child.returncode, 79)
            self.assertFalse(self.output.exists())
            self.assert_ledger(elements(page * 2))
        self.run_export()
        self.assert_output()

    def test_process_exit_after_inserts_before_commit_replays_page(self):  # R04
        code = """
import os, sqlite3, sys
from test_search_export import paging, PageClient, export_search, MODEL, PART
original = sqlite3.connect
class CrashAfterWrite(sqlite3.Connection):
    def executemany(self, statement, params):
        super().executemany(statement, params)
        os._exit(79)
paging.sqlite3.connect = lambda path: original(path, factory=CrashAfterWrite)
export_search(PageClient(), MODEL, [PART], directory=sys.argv[1], page_size=2)
"""
        child = subprocess.run([sys.executable, '-c', code, str(self.directory)],
                               check=False, timeout=30)
        self.assertEqual(child.returncode, 79)
        self.assertTrue(json.loads(self.state.read_text())['Pending'])
        self.assertFalse(self.output.exists())
        self.assert_ledger([])
        self.run_export()
        self.assert_output()

    def test_expired_cursor_replays_without_overlap_in_output(self):  # R12
        client = PageClient()
        original = client.run

        def expire(operation, payload, **kwargs):
            if payload['Cursor'] == 'opaque-1' and len(client.calls) == 1:
                client.calls.append((payload, kwargs))
                raise BimBridgeError('CURSOR_EXPIRED', 'expired')
            return original(operation, payload, **kwargs)

        client.run = expire
        self.run_export(client)
        self.assert_output()
        state = json.loads(self.state.read_text())
        self.assertEqual((state['Restarts'], state['ReprocessedElements']), (1, 2))

    def test_reuses_repairs_and_restores_without_network(self):  # R13–R15
        self.run_export()
        original = self.output.read_bytes()
        original_mtime = self.output.stat().st_mtime_ns
        client = PageClient()
        client.run = offline
        self.run_export(client)
        self.assertEqual(self.output.stat().st_mtime_ns, original_mtime)
        self.output.unlink()
        self.run_export(client)
        self.assertEqual(self.output.read_bytes(), original)
        self.output.write_bytes(b'broken')
        self.run_export(client)
        self.assertEqual(self.output.read_bytes(), original)

    def test_request_snapshot_and_source_identity_fence(self):  # R16–R18
        from types import SimpleNamespace

        client = PageClient()
        client._http = SimpleNamespace(base_url='https://offline.invalid', _token='fixture-secret')
        self.run_export(client, model_version_utc=V1)
        original = self.output.read_bytes()
        before = self.state.read_bytes()
        self.assertNotIn(b'fixture-secret', before)
        client.run = offline
        for changes in (dict(conditions=[Condition('Name')]), dict(logical_operator='Or'),
                        dict(model_key=PART), dict(part_ids=None), dict(model_version_utc=V2)):
            with self.subTest(changes=changes):
                with self.assertRaisesRegex(ValueError, 'different parameters'):
                    self.run_export(client, **(dict(model_version_utc=V1) | changes))
                self.assertEqual(self.output.read_bytes(), original)
                self.assertEqual(self.state.read_bytes(), before)
        client._http.base_url = 'https://other.invalid'
        with self.assertRaisesRegex(ValueError, 'different parameters'):
            self.run_export(client, model_version_utc=V1)
        self.assertEqual(self.output.read_bytes(), original)
        self.assertEqual(self.state.read_bytes(), before)

    def test_missing_ledger_or_manifest_is_explicit(self):  # R19, R25
        self.run_export()
        prior = self.output.read_bytes()
        self.ledger.unlink()
        with self.assertRaisesRegex(IncompleteResult, 'ledger is missing'):
            self.run_export()
        self.assertEqual(self.output.read_bytes(), prior)
        self.state.unlink()
        with self.assertRaises(FileExistsError):
            self.run_export()
        self.assertEqual(self.output.read_bytes(), prior)

    def test_deleted_ledger_row_cannot_publish_subset(self):  # R19
        self.run_export()
        self.output.unlink()
        with closing(sqlite3.connect(self.ledger)) as ledger, ledger:
            ledger.execute('DELETE FROM ids WHERE element=?', (elements(1)[0]['ElementId'],))
        with self.assertRaisesRegex(IncompleteResult, 'recorded progress'):
            self.run_export()
        self.assertFalse(self.output.exists())

    def test_ledger_with_equal_count_cannot_replace_result_with_different_ids(self):  # R19, R25
        self.run_export()
        self.output.unlink()
        with closing(sqlite3.connect(self.ledger)) as ledger, ledger:
            ledger.execute('UPDATE ids SET element=? WHERE element=?',
                           (elements(6)[-1]['ElementId'], elements(1)[0]['ElementId']))
        with self.assertRaisesRegex(IncompleteResult, 'reproduces'):
            self.run_export()
        self.assertFalse(self.output.exists())

    def test_bad_pages_are_rejected(self):  # R20
        for update in (lambda row: dict(row, Elements=[row['Elements'][0]] * 2),
                       lambda row: dict(row, Truncated=True, HasMore=False, NextCursor=None),
                       lambda row: dict(row, Count=len(row['Elements']) + 1),
                       lambda row: dict(row, ModelKey=PART)):
            with self.subTest(update=update), tempfile.TemporaryDirectory() as directory:
                client = PageClient()
                client.transform = update
                with self.assertRaises(IncompleteResult):
                    export_search(client, MODEL, [PART], directory=directory, page_size=2)
                self.assertFalse((Path(directory) / 'ids.jsonl').exists())

    def test_same_element_in_different_parts(self):  # R21
        client = PageClient()
        expected = elements(5)
        expected[1] = dict(expected[0], ModelPartId=MODEL)
        client.transform = lambda row: dict(row, Elements=expected[:2]) if row['NextCursor'] == 'opaque-1' else row
        self.run_export(client, part_ids=[PART, MODEL])
        self.assert_output(expected)

    def test_budget_and_snapshot_failure_do_not_publish(self):  # R22–R23
        with self.assertRaisesRegex(IncompleteResult, 'page budget'):
            self.run_export(max_pages=1)
        self.assert_ledger(elements(2))
        self.assertFalse(self.output.exists())
        changed = PageClient()
        changed.version = V2
        with self.assertRaises(BimBridgeError) as error:
            self.run_export(changed)
        self.assertEqual(error.exception.code, 'MODEL_CHANGED')
        self.assert_ledger(elements(2))
        self.assertFalse(self.output.exists())
        rejected = PageClient()

        def denied(*args, **kwargs):
            raise BimBridgeError('SERVER_ERROR', 'fixture refusal')

        rejected.run = denied
        with self.assertRaises(BimBridgeError) as error:
            self.run_export(rejected)
        self.assertEqual(error.exception.code, 'SERVER_ERROR')
        self.assert_ledger(elements(2))
        self.run_export()
        self.assert_output()

    def test_concurrent_process_cannot_open_directory(self):  # R24
        client = PageClient()
        original = client.run

        def concurrent(*args, **kwargs):
            if not client.calls:
                code = """
import sys
from test_search_export import BimBridgeError, export_search, PageClient, MODEL, PART
try:
    export_search(PageClient(), MODEL, [PART], directory=sys.argv[1], page_size=2)
except BimBridgeError as error:
    sys.exit(71 if error.code == 'EXPORT_IN_USE' else 72)
"""
                child = subprocess.run([sys.executable, '-c', code, str(self.directory)],
                                       check=False, timeout=30)
                self.assertEqual(child.returncode, 71)
            return original(*args, **kwargs)

        client.run = concurrent
        self.run_export(client)
        self.assert_output()

    def test_process_exit_after_publish_preserves_complete_result(self):  # R26
        code = """
import os, sys
from test_search_export import publication, PageClient, export_search, MODEL, PART
publication._atomic_json = lambda *args: os._exit(79)
export_search(PageClient(), MODEL, [PART], directory=sys.argv[1], page_size=2)
"""
        child = subprocess.run([sys.executable, '-c', code, str(self.directory)],
                               check=False, timeout=30)
        self.assertEqual(child.returncode, 79)
        self.assert_output()
        self.assertNotIn('ResultSha256', json.loads(self.state.read_text()))
        client = PageClient()
        client.run = offline
        self.run_export(client)
        self.assert_output()
        self.assertIn('ResultSha256', json.loads(self.state.read_text()))

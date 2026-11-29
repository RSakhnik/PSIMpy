import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from bim_bridge import (Checkpoints, BimBridgeError, IncompleteResult,
                        discover_property_schemas, iter_properties, iter_relations,
                        iter_search_complete, walk_relations)
from bim_bridge.bulk import _batch_complete
from test_bulk import FakeClient, MODEL, PART
from test_paging import MODEL as PAGED_MODEL, PART as PAGED_PART, PageClient

VERSION = '2026-01-01T00:00:00.123456Z'
WORKER = '2026-01-01T00:00:00.1234560Z'
ROW = {'ModelPartId': PART, 'ElementId': MODEL}


class Worker(FakeClient):
    def run(self, operation, payload, **options):
        result = super().run(operation, payload, **options)
        return dict(result, ModelVersionUtc=WORKER)


class BatchVersionTests(unittest.TestCase):
    def test_batch_versions_preserve_ticks_and_require_valid_pinned_timestamp(self):
        for expected, returned in (
            (VERSION, WORKER),
            (VERSION, '2025-12-31T19:00:00.1234560-05:00'),
            (VERSION, '2026-01-01T00:00:00.123456+00:00'),
            ('2026-01-01T00:00:00Z', '2026-01-01T00:00:00.0000000Z'),
        ):
            with self.subTest(returned=returned):
                self.assertTrue(_batch_complete('load-element-properties',
                    dict(ElementIds=[ROW], ModelVersionUtc=expected),
                    dict(Elements=[ROW], ModelVersionUtc=returned)))
        for returned in ('2026-01-01T00:00:00.1234561Z', '2026-01-01T00:00:01.123456Z',
                         None, '', 'invalid', 3, '2026-01-01T00:00:00.123456',
                         '2026-01-01T00:00:00,1234561Z'):
            with self.subTest(returned=returned):
                result = dict(Elements=[ROW], ModelVersionUtc=returned)
                self.assertFalse(_batch_complete('load-element-properties',
                    dict(ElementIds=[ROW], ModelVersionUtc=VERSION), result))
        self.assertFalse(_batch_complete('load-element-properties',
            dict(ElementIds=[ROW], ModelVersionUtc=VERSION), dict(Elements=[ROW])))

    def test_strict_properties_and_relations_accept_worker_result(self):
        for export in (iter_properties, iter_relations):
            with self.subTest(export=export.__name__):
                result, = list(export(Worker(), MODEL, [ROW], model_version_utc=VERSION, strict=True))
                self.assertTrue(result['SnapshotVerified'])
                self.assertEqual(result['ModelVersionUtc'], WORKER)
        with patch.object(Worker, 'run', return_value=dict(Elements=[ROW], ModelVersionUtc='2026-01-01T00:00:00.1234561Z')):
            with self.assertRaises(BimBridgeError) as failure:
                list(iter_properties(Worker(), MODEL, [ROW], model_version_utc=VERSION))
            self.assertEqual(failure.exception.code, 'MODEL_CHANGED')
        with patch.object(Worker, 'run', return_value=dict(Elements=[ROW], ModelVersionUtc=WORKER, Warnings=['partial'])):
            with self.assertRaises(IncompleteResult):
                list(iter_properties(Worker(), MODEL, [ROW], model_version_utc=VERSION))

    def test_discovery_uses_real_strict_property_iterator(self):
        with tempfile.TemporaryDirectory() as directory, patch(
                'bim_bridge.schema_discovery.iter_search_complete',
                return_value=iter([dict(ROW, Name='Pipe', ModelVersionUtc=VERSION)])):
            report = discover_property_schemas(Worker(), MODEL, [PART], Path(directory) / 'schemas.json')
            self.assertEqual(report['Loaded'], 1)
            self.assertEqual(report['Status'], 'search_exhausted')

    def test_checkpoint_saves_and_reuses_worker_timestamp_verbatim(self):
        client = Worker()
        args = dict(model_version_utc=VERSION, strict=True)
        with tempfile.TemporaryDirectory() as directory:
            checkpoint = Checkpoints(client, directory)
            first, = list(iter_properties(client, MODEL, [ROW], checkpoints=checkpoint, **args))
            result_path, = checkpoint.directory.glob('*.result.json')
            self.assertEqual(json.loads(result_path.read_text(encoding='utf-8'))['ModelVersionUtc'], WORKER)
            self.assertEqual(len(list(checkpoint.directory.glob('*.sha256.json'))), 1)
            client.tasks.clear()
            second, = list(iter_properties(client, MODEL, [ROW], checkpoints=Checkpoints(client, directory), **args))
            self.assertEqual(first, second)
            self.assertEqual(client.posts, 1)

    def test_paging_accepts_alternate_wire_spelling_on_next_page(self):
        client = PageClient()
        with tempfile.TemporaryDirectory() as directory:
            iterator = iter_search_complete(client, PAGED_MODEL, [PAGED_PART], page_size=2,
                                            state_path=Path(directory) / 'paging.json')
            client.version = VERSION
            next(iterator)
            client.version = WORKER
            self.assertEqual(len(list(iterator)), 4)

    def test_walk_resume_compares_equivalent_versions(self):
        client = Worker()
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'walk.json'
            list(walk_relations(client, MODEL, [ROW], state_path=path))
            self.assertEqual(list(walk_relations(client, MODEL, [ROW], state_path=path, model_version_utc=WORKER)), [])
            with self.assertRaises(ValueError):
                list(walk_relations(client, MODEL, [ROW], state_path=path,
                                    model_version_utc='2026-01-01T00:00:00.1234561Z'))

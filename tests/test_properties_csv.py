import csv
import tempfile
import unittest
import uuid
from pathlib import Path

from bim_bridge import BimBridgeError, Checkpoints, IncompleteResult, iter_properties, write_properties_csv
from spatial_support import MODEL, elements
from test_bulk import FakeClient

PART = str(uuid.UUID(int=1))
ELEMENT = str(uuid.UUID(int=2))
VERSION = '2026-01-01T00:00:00Z'


def batch():
    return {'ModelVersionUtc': VERSION, 'SnapshotVerified': True,
            'Elements': [{'ModelPartId': PART, 'ElementId': ELEMENT,
                          'PropertySets': [{'Category': 'Common', 'Properties': [
                              {'Name': 'Mass', 'Value': 12, 'Unit': 'kg'}]}]}]}


class CsvTests(unittest.TestCase):
    def test_equivalent_versions_preserve_original_csv_cells(self):
        versions = ['2026-01-01T00:00:00.123456Z', '2026-01-01T00:00:00.1234560Z',
                    '2026-01-01T03:00:00.123456+03:00']
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'properties.csv'
            write_properties_csv((dict(batch(), ModelVersionUtc=value) for value in versions), path)
            with path.open(encoding='utf-8', newline='') as stream:
                self.assertEqual([row['ModelVersionUtc'] for row in csv.DictReader(stream)], versions)

    def test_changed_versions_including_one_tick_fail(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'properties.csv'
            first = dict(batch(), ModelVersionUtc='2026-01-01T00:00:00.123456Z')
            for other in ('2026-01-02T00:00:00Z', '2026-01-01T00:00:00.1234561Z'):
                with self.subTest(other=other):
                    with self.assertRaises(BimBridgeError) as error:
                        write_properties_csv([first, dict(batch(), ModelVersionUtc=other)], path)
                    self.assertEqual(error.exception.code, 'MODEL_CHANGED')
                    self.assertFalse(path.exists())

    def test_invalid_missing_and_unverified_versions_preserve_existing_csv(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'properties.csv'
            write_properties_csv([batch()], path)
            prior = path.read_bytes()
            for invalid, exception in [(None, IncompleteResult), ('', IncompleteResult),
                                       ('not a date', ValueError), ('2026-01-01', ValueError)]:
                with self.subTest(invalid=invalid):
                    with self.assertRaises(exception):
                        write_properties_csv([batch(), dict(batch(), ModelVersionUtc=invalid)],
                                             path, overwrite=True)
                    self.assertEqual(path.read_bytes(), prior)
            with self.assertRaises(IncompleteResult):
                write_properties_csv([dict(batch(), SnapshotVerified=False)], path, overwrite=True)
            self.assertEqual(path.read_bytes(), prior)

    def test_resumes_checkpointed_properties_and_preserves_every_id(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            client = FakeClient()
            checkpoints = Checkpoints(client, root / 'checkpoint')
            requested = elements(5)
            version = '2026-01-01T00:00:00.123456Z'
            wire = '2026-01-01T00:00:00.1234560Z'
            tagged = [dict(row, ModelVersionUtc=(version if index % 2 else wire))
                      for index, row in enumerate(requested)]
            original_run = client.run
            client.run = lambda *args, **kwargs: dict(original_run(*args, **kwargs),
                                                       ModelVersionUtc=wire)

            def batches():
                return iter_properties(client, MODEL, tagged, batch_size=2, checkpoints=checkpoints)

            def fail_after_one():
                yield next(batches())
                raise OSError('fixture interrupted CSV')

            path = root / 'properties.csv'
            with self.assertRaisesRegex(OSError, 'fixture interrupted'):
                write_properties_csv(fail_after_one(), path)
            self.assertFalse(path.exists())
            write_properties_csv(batches(), path)
            with path.open(encoding='utf-8', newline='') as stream:
                actual = {(row['ModelPartId'], row['ElementId']) for row in csv.DictReader(stream)}
            self.assertEqual(actual, {(row['ModelPartId'], row['ElementId']) for row in requested})
            self.assertEqual(client.posts, 3)

    def test_streams_explicit_metadata(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'properties.csv'
            write_properties_csv(iter([batch()]),path)
            with path.open(encoding='utf-8',newline='') as stream:
                rows=list(csv.DictReader(stream))
            self.assertEqual(len(rows),1)
            self.assertEqual(rows[0]['ModelPartId'],PART)
            self.assertEqual(rows[0]['Category'],'Common')
            self.assertEqual(rows[0]['Unit'],'kg')
            self.assertEqual(rows[0]['Value'],'12')

    def test_failure_does_not_publish_partial_csv(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'properties.csv'
            incomplete=dict(batch(),Warnings=['missing'])
            with self.assertRaises(IncompleteResult):
                write_properties_csv(iter([batch(),incomplete]),path)
            self.assertFalse(path.exists())

    def test_element_without_properties_keeps_identifiers(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'properties.csv'
            empty=dict(batch(),Elements=[{'ModelPartId':PART,'ElementId':ELEMENT,'PropertySets':[]}])
            write_properties_csv([empty],path)
            with path.open(encoding='utf-8',newline='') as stream:
                rows=list(csv.DictReader(stream))
            self.assertEqual(rows[0]['ElementId'],ELEMENT)
            self.assertEqual(rows[0]['PropertyName'],'')


if __name__=='__main__':
    unittest.main()

"""Read interrupted operation states written by earlier PSIMpy revisions."""

from contextlib import closing
import json
from pathlib import Path
import shutil
import sqlite3
import tempfile
from types import SimpleNamespace
import unittest

from bim_bridge import iter_search_complete, walk_relations

from test_paging import MODEL, PART, PageClient
from test_relations_walk import RelationsClient, VERSION, item


FIXTURES = Path(__file__).with_name("fixtures") / "persisted_unicode"
ADDRESS = "pilot://сервер/база"
CONDITIONS = [{"Property": "Марка", "Value": "деталь"}]


def connection(client):
    client._http = SimpleNamespace(base_url=ADDRESS, _token="offline-test")
    return client


class PersistedUnicodeTests(unittest.TestCase):
    def test_resume_historical_and_intermediate_relation_journals(self):
        for revision in ("baseline", "intermediate"):
            with self.subTest(revision=revision), tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / "relations.json"
                shutil.copyfile(FIXTURES / f"relations-{revision}.json", path)
                saved = json.loads(path.read_text(encoding="utf-8"))
                client = connection(RelationsClient())
                args = (client, MODEL, [item(1)])
                options = dict(state_path=path, preferred_worker_instance_id="рабочий")
                for changed in (dict(preferred_worker_instance_id="другой"),
                                dict(model_version_utc="2026-01-02T00:00:00Z")):
                    with self.assertRaises(ValueError):
                        list(walk_relations(*args, **(options | changed)))
                client._http.base_url += "/other"
                with self.assertRaises(ValueError):
                    list(walk_relations(*args, **options))
                client._http.base_url = ADDRESS
                self.assertFalse(client.calls)
                rows = list(walk_relations(*args, **options))
                self.assertEqual([row["Element"] for row in rows], [item(2), item(3)])
                resumed = json.loads(path.read_text(encoding="utf-8"))
                self.assertEqual(resumed["Identity"], saved["Identity"])
                self.assertEqual(resumed["ModelVersionUtc"], VERSION)

    def test_resume_historical_paging_journal(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "paging.json"
            shutil.copyfile(FIXTURES / "paging.json", path)
            client = connection(PageClient())
            with closing(sqlite3.connect(str(path) + ".ids.sqlite")) as database:
                database.executescript((FIXTURES / "paging-ledger.sql").read_text(encoding="utf-8"))
            args = (client, MODEL, [PART])
            options = dict(page_size=2, state_path=path, conditions=CONDITIONS)
            with self.assertRaises(ValueError):
                list(iter_search_complete(*args, **(options | {"conditions": [{"Value": "другая"}]})))
            rows = list(iter_search_complete(*args, **options))
            self.assertEqual(len(rows), 4)
            self.assertEqual(len({row["ElementId"] for row in rows}), 4)
            self.assertTrue(all(call[0]["ModelVersionUtc"] == VERSION for call in client.calls))

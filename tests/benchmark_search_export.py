"""Compare durable search + JSONL and export_search on a local cursor fixture."""
import argparse
import json
from pathlib import Path
import tempfile
from time import perf_counter
import tracemalloc
from uuid import UUID

from bim_bridge import export_search, iter_search_complete, write_jsonl
from spatial_support import MODEL, PART, V1


class Fixture:
    def __init__(self, count):
        self.count = count
        self.rows = 0
        self.seconds = 0

    def supports(self, *args, **kwargs):
        return True

    def run(self, operation, payload, **kwargs):
        start = perf_counter()
        offset = int(payload['Cursor'] or 0)
        end = min(offset + payload['PageSize'], self.count)
        rows = [dict(ModelPartId=PART, ElementId=str(UUID(int=i + 1)))
                for i in range(offset, end)]
        result = dict(Elements=rows, ModelVersionUtc=V1, HasMore=end < self.count,
                      Truncated=end < self.count,
                      NextCursor=str(end) if end < self.count else None,
                      CursorWorkerInstanceId='fixture')
        self.rows += len(rows)
        self.seconds += perf_counter() - start
        return result


def measure(count, mode, trace_memory):
    with tempfile.TemporaryDirectory() as work:
        directory = Path(work)
        client = Fixture(count)
        if trace_memory:
            tracemalloc.start()
        start = perf_counter()
        if mode == 'legacy':
            rows = iter_search_complete(client, MODEL, [PART], state_path=directory/'search.json',
                                        page_size=1000)
            path = write_jsonl(rows, directory/'ids.jsonl')
        else:
            path = export_search(client, MODEL, [PART], directory=directory, page_size=1000)
        elapsed = perf_counter() - start
        peak = tracemalloc.get_traced_memory()[1] if trace_memory else None
        if trace_memory:
            tracemalloc.stop()
        data = dict(mode=mode, count=count, seconds=elapsed, rows_per_second=count / elapsed,
                    fixture_seconds=client.seconds, python_peak_bytes=peak,
                    state_bytes=sum(p.stat().st_size for p in directory.iterdir() if p != path),
                    result_bytes=path.stat().st_size)
        if mode == 'export':
            path.unlink()
            client = Fixture(count)
            start = perf_counter()
            path = export_search(client, MODEL, [PART], directory=directory, page_size=1000)
            data.update(recovery_seconds=perf_counter() - start, recovery_received_rows=client.rows)
        with path.open(encoding='utf-8') as stream:
            assert { (row['ModelPartId'], row['ElementId']) for row in map(json.loads, stream) } == {
                (PART, str(UUID(int=i + 1))) for i in range(count)
            }
        return data


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('counts', nargs='+', type=int)
    parser.add_argument('--mode', choices=['legacy', 'export'])
    parser.add_argument('--trace-memory', action='store_true')
    args = parser.parse_args()
    for size in args.counts:
        for mode in ([args.mode] if args.mode else ['legacy', 'export']):
            print(json.dumps(measure(size, mode, args.trace_memory)), flush=True)

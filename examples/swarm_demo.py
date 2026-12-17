"""Produce actual local worker/recovery events for two synthetic swarms (no model calls)."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import sys
import time
from uuid import uuid4

# Also runnable as `python3 examples/swarm_demo.py` from a source checkout.
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from agent_mapreduce.core import KeywordBackend  # noqa: E402
from agent_mapreduce.runner import run  # noqa: E402


class DemoBackend(KeywordBackend):
    """The delay is deliberate so people can see real demo work in the viewer."""

    def __init__(self, keyword, failing_id=None):
        super().__init__(keyword)
        self.failing_id = failing_id

    def map(self, items, task):
        time.sleep(1.2)
        if any(item['id'] == self.failing_id for item in items):
            raise RuntimeError('simulated worker interruption')
        return super().map(items, task)


def demo(source, out, keyword, failing_id):
    opts = {'backend': 'keyword', 'model': None, 'task': '', 'keyword': keyword,
            'select': '', 'offset': 0, 'limit': None, 'shard_size': 3}
    report = run(source, out, opts, DemoBackend(keyword, failing_id),
                 workers=2, retries=0, resume=False)
    if failing_id is not None:
        if report['complete']:
            raise RuntimeError('expected an injected demonstration failure')
        print(f"{out.name}: {report['processed']}/{report['selected']}; resuming shortly", flush=True)
        time.sleep(2)
        report = run(source, out, opts, DemoBackend(keyword),
                     workers=2, retries=0, resume=True)
    print(f"{out.name}: {report['processed']}/{report['selected']} complete", flush=True)
    return bool(report['complete'])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--runs', type=Path, default=Path('runs'))
    args = parser.parse_args()
    suffix = uuid4().hex[:8]
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [
            pool.submit(demo, ROOT / 'examples/launches.jsonl', args.runs / f'launches-{suffix}',
                        'meeting notes', None),
            pool.submit(demo, ROOT / 'examples/docs.jsonl', args.runs / f'docs-recovery-{suffix}',
                        'team space', 'archive'),
        ]
        return 0 if all(future.result() for future in futures) else 1


if __name__ == '__main__':
    raise SystemExit(main())

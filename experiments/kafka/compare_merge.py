"""Run immediate-vs-completed Kafka writes with identical 5% root samples.

Only fresh bench_merge_* indices are created. Production config is never read.
Run from repository root: python experiments/kafka/compare_merge.py
"""
import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from copy import deepcopy
import hashlib
import json
import logging
import math
from pathlib import Path
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
import mgclient
import yaml
from opensearchpy.helpers import scan
from opensearch_loader.config import Config
from opensearch_loader.loader import Loader
from opensearch_loader.opensearch_client import OpenSearchClient
from opensearch_loader.process_pipeline import QueryPool
from merge_transport import KafkaWrites


def normalized(value):
    if isinstance(value, dict):
        return {k: normalized(v) for k, v in value.items()}
    if isinstance(value, list):
        return sorted((normalized(v) for v in value), key=lambda v: json.dumps(v, sort_keys=True))
    return value


class SampleWrites:
    def __init__(self, writer):
        self.writer = writer
        self.ids = set()
        self.input_operations = 0
        self.excluded_updates = 0

    def __getattr__(self, key):
        return getattr(self.writer, key)

    def bulk_upsert(self, index, docs, id_field, **kwargs):
        self.ids.update(str(d[id_field]) for d in docs if d.get(id_field))
        self.input_operations += sum(bool(d.get(id_field)) for d in docs)
        self.writer.bulk_upsert(index, docs, id_field, **kwargs)

    def bulk_update(self, index, docs, id_field, **kwargs):
        rows = [d for d in docs if d.get(id_field) and str(d[id_field]) in self.ids]
        self.excluded_updates += len(docs)-len(rows)
        self.input_operations += len(rows)
        self.writer.bulk_update(index, rows, id_field, **kwargs)


def run_mode(mode, specs, out, args, stamp):
    client = OpenSearchClient('http://127.0.0.1:19204')
    writer = KafkaWrites(client, f'os-merge-{stamp}-{mode}', out, mode, workers=4)
    pool = QueryPool({'host': '127.0.0.1', 'port': 17689}, workers=4)
    started = time.monotonic()
    rows = []
    assets = ROOT/'tmp/all-index-worker-validation'

    def task(spec):
        name = spec['index_name']
        target = f'bench_merge_{stamp}_{mode}_{name}'
        cfg = Config()
        cfg.config = {'memgraph': {'host': '127.0.0.1', 'port': 17689},
                      'opensearch': {'host': 'http://127.0.0.1:19204'},
                      'clear_existing_indices': False, 'allow_index_creation': True,
                      'about_file': str(assets/'about.yaml')}
        loader = Loader(cfg, query_pool=pool)
        original = loader.opensearch
        wrapped = SampleWrites(writer)
        loader.opensearch = wrapped
        loader.partition_mode = True
        start = time.monotonic()
        print('START', mode, name, flush=True)
        try:
            if spec.get('type') == 'model':
                loader.read_model([str(assets/'cds-model.yml'), str(assets/'cds-model-props.yml')])
            count = loader._process_index_serial(dict(spec, index_name=target))
            writer.complete(target)
            duration = time.monotonic()-start
            actual = client.client.count(index=target)['count']
            expected = len(wrapped.ids) if wrapped.ids else count
            if actual != expected:
                raise AssertionError((name, expected, actual))
            if mode == 'merge' and wrapped.ids and writer.metrics[target]['operations'] != actual:
                raise AssertionError('Merged mode must write each final document exactly once')
            hashes, raw_hashes = [], []
            for hit in scan(client.client, index=target, size=1000):
                raw_hashes.append((hit['_id'], hashlib.sha256(json.dumps(hit['_source'], sort_keys=True).encode()).hexdigest()))
                hashes.append((hit['_id'], hashlib.sha256(json.dumps(normalized(hit['_source']), sort_keys=True).encode()).hexdigest()))
            digest = lambda h: hashlib.sha256(json.dumps(sorted(h)).encode()).hexdigest()
            result = dict(index=name, target=target, documents=actual, seconds=duration,
                        query_seconds=sum(map(sum, loader.query_timings.values())),
                        input_operations=wrapped.input_operations, excluded_updates=wrapped.excluded_updates,
                        content_digest=digest(hashes), raw_digest=digest(raw_hashes),
                        **dict(writer.metrics[target]), error=None)
            # Only this run's fresh disposable index. Keep hashes, not extra shards
            # whose heap/cache pressure would distort the next mode's measurement.
            if not target.startswith(f'bench_merge_{stamp}_'):
                raise AssertionError('Unexpected cleanup target')
            client.client.indices.delete(index=target)
            return result
        except Exception as exc:
            logging.exception('Index failed: %s', name)
            return dict(index=name, target=target, seconds=time.monotonic()-start, error=repr(exc))
        finally:
            loader.opensearch = original
            loader.close()

    try:
        with ThreadPoolExecutor(max_workers=4) as executor:
            jobs = [executor.submit(task, deepcopy(s)) for s in specs]
            for job in as_completed(jobs):
                row = job.result()
                rows.append(row)
                print('RESULT', mode, json.dumps(row), flush=True)
                (out/f'{mode}-progress.json').write_text(json.dumps(rows, indent=2))
        result = dict(mode=mode, wall_seconds=time.monotonic()-started, indices=rows,
                      success=all(not r['error'] for r in rows))
        (out/f'{mode}-results.json').write_text(json.dumps(result, indent=2))
        return result
    finally:
        writer.shutdown()
        pool.close()
        client.client.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--selected-indices', nargs='+')
    parser.add_argument('--sample-percent', type=float, default=5)
    parser.add_argument('--modes', nargs='+', default=['immediate', 'merge'], choices=['immediate', 'merge'])
    args = parser.parse_args()
    if not 0 < args.sample_percent <= 5:
        parser.error('This experiment is limited to 5%')
    stamp = str(int(time.time()))
    out = ROOT/'tmp'/f'kafka-merge-{stamp}'
    out.mkdir()
    logging.basicConfig(filename=out/'loader.log', level=logging.INFO,
                        format='%(asctime)s %(message)s')
    logging.getLogger('opensearch').setLevel(logging.WARNING)
    source = ROOT/'tmp/general-commons-query-pairs/backend/src/main/resources/yaml/indices.yaml'
    specs = yaml.safe_load(source.read_text())['indices']
    if args.selected_indices:
        specs = [s for s in specs if s['index_name'] in args.selected_indices]
        if {s['index_name'] for s in specs} != set(args.selected_indices):
            raise ValueError('Unknown selected index')
    samples = {}
    conn = mgclient.connect(host='127.0.0.1', port=17689)
    conn.autocommit = True
    cursor = conn.cursor()
    for spec in specs:
        if 'initial_query' not in spec:
            continue
        for query in [spec['initial_query']]+spec.get('update_queries', []):
            match = re.match(r'\s*MATCH\s*\((\w+):(\w+)\)', query['query'])
            if not match:
                raise ValueError('Unsupported sampling root')
            alias, label = match.groups()
            if label not in samples:
                cursor.execute(f'MATCH (n:{label}) RETURN count(n)')
                total = cursor.fetchone()[0]
                cursor.execute(f'MATCH (n:{label}) RETURN id(n) ORDER BY id(n) LIMIT $n',
                               {'n': max(1, math.ceil(total*args.sample_percent/100))})
                samples[label] = dict(total=total, ids=[r[0] for r in cursor.fetchall()])
            query['query'] = f'UNWIND $benchmark_nodes AS node_id MATCH ({alias}:{label}) WHERE id({alias})=node_id WITH {alias}\n'+query['query']
            query.setdefault('variables', {})['benchmark_nodes'] = samples[label]['ids']
    conn.close()
    client = OpenSearchClient('http://127.0.0.1:19204')
    health = client.client.cluster.health()
    if health['number_of_data_nodes'] != 2:
        raise RuntimeError('Expected two local OpenSearch data nodes')
    client.client.close()
    (out/'manifest.json').write_text(json.dumps(dict(sample_percent=args.sample_percent,
        sample_definition='First 5% internal IDs per query root label; updates outside initial sample excluded; static/model indexes fully loaded',
        source=str(source), source_sha256=hashlib.sha256(source.read_bytes()).hexdigest(),
        index_workers=4, query_workers=4, consumers=4, max_batch_documents=5000,
        samples=samples, modes=args.modes), indent=2))
    print('ARTIFACT_DIR', out, flush=True)
    results = [run_mode(mode, specs, out, args, stamp) for mode in args.modes]
    if len(results) == 2:
        by_mode = {r['mode']: r for r in results}
        before = {r['index']: r for r in by_mode['immediate']['indices']}
        comparison = []
        for after in by_mode['merge']['indices']:
            prior = before[after['index']]
            valid = not prior['error'] and not after['error']
            comparison.append(dict(index=after['index'],
                content_equal=valid and prior['content_digest'] == after['content_digest'],
                raw_equal=valid and prior['raw_digest'] == after['raw_digest'],
                baseline_seconds=prior['seconds'], merged_seconds=after['seconds']))
        (out/'comparison.json').write_text(json.dumps(comparison, indent=2))
        print('COMPARISON', json.dumps(comparison), flush=True)
        if not all(row['content_equal'] for row in comparison):
            raise AssertionError('Final documents differ or an index failed; inspect comparison.json')
    print('FINISHED', out, flush=True)
    if not all(result['success'] for result in results):
        sys.exit(1)


if __name__ == '__main__':
    main()

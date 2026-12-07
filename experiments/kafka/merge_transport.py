"""Local A/B transport. Fresh topics only; restart/recovery is deliberately fail-fast.

Received ACKs provide backpressure, but are NOT durable completion acknowledgements.
Each partition receives an explicit complete marker after all index patches. Only
that marker emits final documents in merge mode. No offsets are committed while
documents exist only in memory. This experiment does not promise exactly-once I/O.
"""
import copy
import json
import logging
import resource
import subprocess
import sys
import threading
import time
from collections import defaultdict
from pathlib import Path
from zlib import crc32

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))


def merge_patch(target, patch):
    """Match partial-doc updates: recursive objects, replace arrays/scalars/null."""
    for key, value in patch.items():
        if isinstance(value, dict) and isinstance(target.get(key), dict):
            merge_patch(target[key], value)
        else:
            target[key] = copy.deepcopy(value)


class Documents:
    def __init__(self):
        self.docs = {}

    def apply(self, method, rows, key):
        for row in rows:
            if not row.get(key):
                continue
            identity = str(row[key])
            if method == 'bulk_upsert':
                self.docs[identity] = copy.deepcopy(row)
            elif method == 'bulk_update' and identity in self.docs:
                merge_patch(self.docs[identity], {k: v for k, v in row.items() if k != key})
            elif method != 'bulk_update':
                raise ValueError(method)


def kafka_producer():
    from confluent_kafka import Producer
    return Producer({'bootstrap.servers': '127.0.0.1:19092',
                     'enable.idempotence': True, 'message.max.bytes': 12*1024*1024,
                     'compression.type': 'gzip'})


def consume(topic, partition, mode):
    from confluent_kafka import Consumer, TopicPartition, OFFSET_BEGINNING
    from opensearchpy.helpers import bulk
    from opensearch_loader.opensearch_client import OpenSearchClient
    logging.basicConfig(level=logging.WARNING)
    c = Consumer({'bootstrap.servers': '127.0.0.1:19092', 'group.id': topic,
                  'enable.auto.commit': False, 'max.partition.fetch.bytes': 12*1024*1024})
    c.assign([TopicPartition(topic, partition, OFFSET_BEGINNING)])
    p = kafka_producer()
    client = OpenSearchClient('http://127.0.0.1:19204')
    states = defaultdict(Documents)
    completed = set()
    last_seq = -1
    try:
        while True:
            message = c.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(str(message.error()))
            task = json.loads(message.value())
            ack = {'seq': task['seq'], 'index': task['index'], 'partition': partition,
                   'merge_seconds': 0., 'write_seconds': 0., 'operations': 0,
                   'complete': task['kind'] == 'complete', 'error': None}
            try:
                if task['seq'] <= last_seq:
                    raise RuntimeError('Out-of-order sequence')
                last_seq = task['seq']
                index = task['index']
                if index in completed:
                    raise RuntimeError('Data received after completion')
                if task['kind'] == 'data':
                    t = time.monotonic()
                    if mode == 'merge':
                        states[index].apply(task['method'], task['rows'], task['key'])
                        ack['merge_seconds'] = time.monotonic() - t
                        # Safety limit for this 5% experiment, not disk-backed recovery.
                        if resource.getrusage(resource.RUSAGE_SELF).ru_maxrss > 3*1024**3:
                            raise MemoryError('Consumer exceeded 3 GiB RSS limit')
                    else:
                        getattr(client, task['method'])(index, task['rows'], task['key'])
                        ack['write_seconds'] = time.monotonic() - t
                        ack['operations'] = len(task['rows'])
                elif task['kind'] == 'complete':
                    if mode == 'merge':
                        t = time.monotonic()
                        docs = states[index].docs
                        actions = ({'_op_type': 'index', '_index': index, '_id': k,
                                    '_source': v} for k, v in docs.items())
                        success, failed = bulk(client.client, actions, chunk_size=5000,
                                               max_chunk_bytes=5*1024*1024, refresh=False)
                        if failed or success != len(docs):
                            raise RuntimeError('Incomplete final bulk')
                        ack['operations'] = success
                        ack['write_seconds'] = time.monotonic() - t
                        del states[index]
                    completed.add(index)
                else:
                    raise ValueError('Unknown message kind')
            except Exception as exc:
                ack['error'] = repr(exc)
            ack['peak_rss_bytes'] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            p.produce(topic+'-ack', json.dumps(ack).encode())
            if p.flush(30):
                raise RuntimeError('ACK delivery failed')
            if ack['error']:
                raise RuntimeError(ack['error'])
    finally:
        c.close()
        client.client.close()


class KafkaWrites:
    def __init__(self, delegate, topic, out, mode, workers=4):
        from confluent_kafka import Consumer, TopicPartition, OFFSET_BEGINNING
        from confluent_kafka.admin import AdminClient, NewTopic
        self.delegate, self.topic, self.mode, self.workers = delegate, topic, mode, workers
        self.lock = threading.RLock()
        self.seq = 0
        self.pending = {}
        self.metrics = defaultdict(lambda: {'merge_seconds': 0., 'write_seconds': 0.,
                                           'operations': 0, 'peak_rss_bytes': 0,
                                           'completed_partitions': 0})
        self.logs, self.children = [], []
        admin = AdminClient({'bootstrap.servers': '127.0.0.1:19092'})
        for future in admin.create_topics([NewTopic(topic, workers, 1),
                                           NewTopic(topic+'-ack', 1, 1)]).values():
            future.result(30)
        self.p = kafka_producer()
        self.c = Consumer({'bootstrap.servers': '127.0.0.1:19092',
                           'group.id': topic+'-parent', 'enable.auto.commit': False})
        self.c.assign([TopicPartition(topic+'-ack', 0, OFFSET_BEGINNING)])
        for lane in range(workers):
            log = open(out/f'{mode}-consumer-{lane}.log', 'w')
            self.logs.append(log)
            self.children.append(subprocess.Popen([sys.executable, __file__, topic,
                                                   str(lane), mode], stdout=log, stderr=log))

    def __getattr__(self, key):
        return getattr(self.delegate, key)

    def _receive(self, timeout=.1):
        if any(child.poll() is not None for child in self.children):
            raise RuntimeError('Consumer exited; inspect consumer logs')
        self.p.poll(0)
        message = self.c.poll(timeout)
        if message is None:
            return
        if message.error():
            raise RuntimeError(str(message.error()))
        ack = json.loads(message.value())
        if ack['error']:
            raise RuntimeError(ack['error'])
        if ack['seq'] not in self.pending:
            raise RuntimeError('Unexpected ACK')
        del self.pending[ack['seq']]
        metric = self.metrics[ack['index']]
        for key in ('merge_seconds', 'write_seconds', 'operations'):
            metric[key] += ack[key]
        metric['peak_rss_bytes'] = max(metric['peak_rss_bytes'], ack['peak_rss_bytes'])
        metric['completed_partitions'] += int(ack['complete'])

    def send(self, index, lane, **body):
        with self.lock:
            start = time.monotonic()
            while len(self.pending) >= 10:
                self._receive()
                if time.monotonic()-start > 1200:
                    raise TimeoutError('Consumer backpressure timeout')
            self.seq += 1
            self.pending[self.seq] = index
            payload = json.dumps(dict(body, index=index, seq=self.seq)).encode()
            self.p.produce(self.topic, payload, partition=lane)
            self.p.poll(0)

    def _write(self, method, index, docs, key=None, **kwargs):
        key = key or kwargs['id_field']
        partitions = [[] for _ in range(self.workers)]
        for row in docs:
            if row.get(key):
                lane = crc32(str(row[key]).encode()) % self.workers
                partitions[lane].append(row)
        for lane, rows in enumerate(partitions):
            batch, size = [], 0
            for row in rows:
                n = len(json.dumps(row).encode())
                if n > 5*1024*1024:
                    raise ValueError('Single document exceeds message budget')
                if batch and (len(batch) >= 5000 or size+n > 5*1024*1024):
                    self.send(index, lane, kind='data', method=method, rows=batch, key=key)
                    batch, size = [], 0
                batch.append(row)
                size += n
            if batch:
                self.send(index, lane, kind='data', method=method, rows=batch, key=key)

    def bulk_upsert(self, *args, **kwargs):
        self._write('bulk_upsert', *args, **kwargs)

    def bulk_update(self, *args, **kwargs):
        self._write('bulk_update', *args, **kwargs)

    def drain(self, index):
        with self.lock:
            if self.p.flush(30):
                raise RuntimeError('Producer flush failed')
        start = time.monotonic()
        while True:
            with self.lock:
                if index not in self.pending.values():
                    return
                self._receive()
            if time.monotonic()-start > 1200:
                raise TimeoutError('Index ACK timeout')

    def refresh_index(self, index):
        self.drain(index)
        if self.mode == 'immediate':
            self.delegate.refresh_index(index)

    def complete(self, index):
        for lane in range(self.workers):
            self.send(index, lane, kind='complete')
        self.drain(index)
        if self.metrics[index]['completed_partitions'] != self.workers:
            raise RuntimeError('Missing completion ACK')
        self.delegate.refresh_index(index)

    def upsert_document(self, index, identity, doc):
        # About-page source is preserved: synthetic routing key removed at finish
        # is not needed; these tiny static pages use the existing direct path.
        self.delegate.upsert_document(index, identity, doc)

    def upsert_pages(self, index, pages):
        for identity, document in pages:
            self.upsert_document(index, identity, document)

    def shutdown(self):
        for child in self.children:
            child.terminate()
        for child in self.children:
            child.wait(timeout=15)
        for log in self.logs:
            log.close()
        self.c.close()


if __name__ == '__main__':
    consume(sys.argv[1], int(sys.argv[2]), sys.argv[3])

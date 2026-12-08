"""Task-local merge transport. Fresh topics only; restart/recovery is fail-fast.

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

import os
import uuid

logger = logging.getLogger("OpenSearchLoader")

def rss_bytes():
    value = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return value if sys.platform == "darwin" else value * 1024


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
    return Producer({'bootstrap.servers': os.environ['LOADER_KAFKA_BROKER'],
                     'enable.idempotence': True, 'message.max.bytes': 12*1024*1024,
                     'compression.type': 'gzip'})


def consume(topic, partition, mode, config, memory_mb):
    from confluent_kafka import Consumer, TopicPartition, OFFSET_BEGINNING
    from opensearchpy.helpers import bulk
    from opensearch_loader.opensearch_client import OpenSearchClient
    logging.basicConfig(level=logging.WARNING)
    c = Consumer({'bootstrap.servers': os.environ['LOADER_KAFKA_BROKER'], 'group.id': topic,
                  'enable.auto.commit': False, 'max.partition.fetch.bytes': 12*1024*1024})
    c.assign([TopicPartition(topic, partition, OFFSET_BEGINNING)])
    p = kafka_producer()
    client = OpenSearchClient(**config)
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
                        if rss_bytes() > memory_mb * 1024**2:
                            raise MemoryError(f'Consumer exceeded {memory_mb} MiB RSS limit; increase task memory and kafka_merge_memory_mb or reduce index_workers')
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
            ack['peak_rss_bytes'] = rss_bytes()
            p.produce(topic+'-ack', json.dumps(ack).encode())
            if p.flush(30):
                raise RuntimeError('ACK delivery failed')
            if ack['error']:
                raise RuntimeError(ack['error'])
    finally:
        c.close()
        client.client.close()


class KafkaWrites:
    def __init__(self, delegate, config, workers=4, queue_batches=10, memory_mb=1024):
        if workers < 1 or queue_batches < 1 or memory_mb < 1:
            raise ValueError("Kafka worker, queue and memory limits must be positive")
        topic, mode = "loader-merge-" + uuid.uuid4().hex, "merge"
        self.capacity = queue_batches
        from confluent_kafka import Consumer, TopicPartition, OFFSET_BEGINNING
        from confluent_kafka.admin import AdminClient, NewTopic
        self.delegate, self.topic, self.mode, self.workers = delegate, topic, mode, workers
        self.lock = threading.RLock()
        self.seq = 0
        self.pending = {}
        self.failure = None
        self.metrics = defaultdict(lambda: {'merge_seconds': 0., 'write_seconds': 0.,
                                           'operations': 0, 'peak_rss_bytes': 0,
                                           'completed_partitions': 0})
        self.logs, self.children = [], []
        admin = AdminClient({'bootstrap.servers': os.environ['LOADER_KAFKA_BROKER']})
        for future in admin.create_topics([NewTopic(topic, workers, 1),
                                           NewTopic(topic+'-ack', 1, 1)]).values():
            future.result(30)
        self.p = kafka_producer()
        self.c = Consumer({'bootstrap.servers': os.environ['LOADER_KAFKA_BROKER'],
                           'group.id': topic+'-parent', 'enable.auto.commit': False})
        self.c.assign([TopicPartition(topic+'-ack', 0, OFFSET_BEGINNING)])
        try:
            for lane in range(workers):
                child = subprocess.Popen([sys.executable, '-m', 'opensearch_loader.kafka_merge',
                                          topic, str(lane), mode], stdin=subprocess.PIPE, text=True)
                self.children.append(child)
                child.stdin.write(json.dumps({'config': config, 'memory_mb': memory_mb}))
                child.stdin.close()
        except BaseException:
            self.shutdown()
            raise

    def __getattr__(self, key):
        return getattr(self.delegate, key)

    def _receive(self, timeout=.1):
        if self.failure:
            raise RuntimeError(self.failure)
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
            self.failure = ack['error']
            raise RuntimeError(self.failure)
        if ack['seq'] not in self.pending:
            raise RuntimeError('Unexpected ACK')
        del self.pending[ack['seq']]
        if ack['complete'] or ack['seq'] % 50 == 0:
            logger.info("%s: Kafka consumer ACK: seq=%s complete=%s operations=%s peak_rss_mib=%.1f",
                        ack['index'], ack['seq'], ack['complete'], ack['operations'],
                        ack['peak_rss_bytes'] / 1024**2)
        metric = self.metrics[ack['index']]
        for key in ('merge_seconds', 'write_seconds', 'operations'):
            metric[key] += ack[key]
        metric['peak_rss_bytes'] = max(metric['peak_rss_bytes'], ack['peak_rss_bytes'])
        metric['completed_partitions'] += int(ack['complete'])

    def send(self, index, lane, **body):
        with self.lock:
            if self.failure:
                raise RuntimeError(self.failure)
            start = time.monotonic()
            while len(self.pending) >= self.capacity:
                self._receive()
                if time.monotonic()-start > 1200:
                    raise TimeoutError('Consumer backpressure timeout')
            self.seq += 1
            self.pending[self.seq] = index
            payload = json.dumps(dict(body, index=index, seq=self.seq)).encode()
            def delivered(error, message):
                if error:
                    self.failure = 'Kafka delivery failed: ' + str(error)
            self.p.produce(self.topic, payload, partition=lane, on_delivery=delivered)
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
                if self.failure:
                    raise RuntimeError(self.failure)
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
        logger.info('%s: Kafka merge completed: %s', index, dict(self.metrics[index]))

    def upsert_document(self, index, identity, doc):
        # About-page source is preserved: synthetic routing key removed at finish
        # is not needed; these tiny static pages use the existing direct path.
        self.delegate.upsert_document(index, identity, doc)

    def upsert_pages(self, index, pages):
        for identity, document in pages:
            self.upsert_document(index, identity, document)

    def shutdown(self):
        for child in self.children:
            if child.poll() is None:
                child.terminate()
        for child in self.children:
            try:
                child.wait(timeout=15)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
        for log in self.logs:
            log.close()
        self.c.close()

    close = shutdown

if __name__ == '__main__':
    settings = json.load(sys.stdin)
    consume(sys.argv[1], int(sys.argv[2]), sys.argv[3], **settings)

"""In-memory document merging in a dedicated IPC subprocess (no Kafka)."""
from collections import defaultdict
import time
from .document_merge import Documents, rss_bytes
from .opensearch_client import OpenSearchClient


class MergeConsumer:
    def __init__(self, opensearch, memory_mb=4096):
        if memory_mb < 1:
            raise ValueError('Merge memory limit must be positive')
        self.client = OpenSearchClient(**opensearch)
        self.memory_mb = memory_mb
        self.states = defaultdict(Documents)
        self.completed = set()
        self.failed = False

    def call(self, method, index, *args, **kwargs):
        if self.failed:
            raise RuntimeError('Merge consumer previously failed; restart the run')
        try:
            if index in self.completed:
                raise RuntimeError('Data received after index completion')
            started = time.monotonic()
            operations = 0
            if method in ('bulk_upsert', 'bulk_update'):
                rows, key = args
                self.states[index].apply(method, rows, key)
            elif method == 'upsert_document':
                identity, doc = args
                import copy
                self.states[index].docs[str(identity)] = copy.deepcopy(doc)
            elif method == 'complete':
                from opensearchpy.helpers import bulk
                docs = self.states[index].docs
                actions = ({'_op_type': 'index', '_index': index, '_id': key,
                            '_source': doc} for key, doc in docs.items())
                operations, failed = bulk(self.client.client, actions, chunk_size=5000,
                                          max_chunk_bytes=5*1024*1024, refresh=False)
                if failed or operations != len(docs):
                    raise RuntimeError('Incomplete final bulk write')
                del self.states[index]
                self.completed.add(index)
            else:
                raise ValueError('Unsupported merge operation')
            peak = rss_bytes()
            if peak > self.memory_mb * 1024**2:
                raise MemoryError(f'Merge consumer exceeded {self.memory_mb} MiB RSS limit')
            return {'operations': operations, 'complete': method == 'complete',
                    'wall': time.monotonic()-started, 'peak_rss_bytes': peak}
        except Exception:
            self.failed = True
            raise

    def close(self):
        self.client.client.close()

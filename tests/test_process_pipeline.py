import threading
import time
import unittest
from unittest.mock import Mock, patch
from opensearch_loader.process_pipeline import ProcessWrites, QueryPool, positive_workers, load_with_processes


class FakeWorker:
    def __init__(self, *args):
        self.process = Mock(pid=id(self))
        self.calls = []
        self.closed = False

    def call(self, method, *args, **kwargs):
        if method == 'execute_query':
            time.sleep(.02)
            return []
        self.calls.append((method, args))
        if any(d.get('fail') for d in args[1]):
            raise RuntimeError('failed lane')
        time.sleep(.02)

    def close(self):
        self.closed = True


class ProcessPipelineTests(unittest.TestCase):
    def test_pipeline_selects_writer_and_cleans_up_on_success_or_failure(self):
        for queued in (False, True):
            for failing in (False, True):
                with self.subTest(queued=queued, failing=failing):
                    loader = Mock()
                    original_reader = loader.memgraph
                    original_writer = loader.opensearch
                    settings = {'query_workers': 2, 'write_workers': 4,
                                'index_workers': 2, 'process_write_queue': queued,
                                'write_queue_batches': 10}
                    loader.config.get.side_effect = lambda key, default=None: settings.get(key, default)
                    with patch('opensearch_loader.process_pipeline.QueryPool') as query, \
                         patch('opensearch_loader.process_pipeline.ProcessWrites') as direct, \
                         patch('opensearch_loader.process_pipeline.QueuedProcessWrites') as queue_writer:
                        query.return_value.workers = [Mock(), Mock()]
                        selected, unused = (queue_writer, direct) if queued else (direct, queue_writer)
                        def execute():
                            self.assertIs(loader._query_pool, query.return_value)
                            self.assertIs(loader._shared_writer, selected.return_value)
                            self.assertIs(loader.memgraph.pool, query.return_value)
                            if failing:
                                raise RuntimeError('load failed')
                            return 'loaded'
                        loader._load.side_effect = execute
                        if failing:
                            with self.assertRaisesRegex(RuntimeError, 'load failed'):
                                load_with_processes(loader)
                        else:
                            self.assertEqual(load_with_processes(loader), 'loaded')
                        options = {'queue_batches': 10} if queued else {}
                        selected.assert_called_once_with(original_writer,
                            loader.config.get_opensearch_config.return_value, 4, **options)
                        unused.assert_not_called()
                        query.assert_called_once_with(loader.config.get_memgraph_config.return_value, 2)
                        selected.return_value.close.assert_called_once_with()
                        query.return_value.close.assert_called_once_with()
                    self.assertIs(loader.memgraph, original_reader)
                    self.assertIsNone(loader._query_pool)
                    self.assertIsNone(loader._shared_writer)

    @patch('opensearch_loader.process_pipeline.Worker', FakeWorker)
    def test_id_order_barrier_and_failure_drains_other_lanes(self):
        writer = ProcessWrites(Mock(), {}, 4)
        try:
            writer.bulk_upsert('a', [{'id':str(i)} for i in range(8)], 'id')
            writer.bulk_update('a', [{'id':str(i), 'v':1} for i in range(8)], 'id')
            for lane, child in enumerate(writer.children):
                self.assertEqual([m for m, _ in child.calls], ['bulk_upsert','bulk_update'])
                self.assertEqual([d['id'] for d in child.calls[0][1][1]], [str(lane),str(lane+4)])
            with self.assertRaisesRegex(RuntimeError, 'failed lane'):
                writer.bulk_update('a', [{'id':'0','fail':True},{'id':'1'}], 'id')
            # A later retry is submitted only after ALL previous lanes completed.
            self.assertEqual(len(writer.children[1].calls), 3)
        finally:
            writer.close()
        self.assertTrue(all(c.closed for c in writer.children))

    @patch('opensearch_loader.process_pipeline.Worker', FakeWorker)
    def test_query_pool_shared_and_closed(self):
        pool=QueryPool({},4)
        try:
            from concurrent.futures import ThreadPoolExecutor
            with ThreadPoolExecutor(max_workers=8) as threads:
                results=list(threads.map(lambda _:pool.execute('RETURN 1',{}),range(8)))
            self.assertEqual(results,[[]]*8)
            self.assertEqual(pool.available.qsize(),4)
        finally:pool.close()
        self.assertTrue(all(c.closed for c in pool.workers))

    def test_counts(self):
        for value in [0,-1,True,1.5]:
            with self.assertRaises(ValueError):positive_workers(value)

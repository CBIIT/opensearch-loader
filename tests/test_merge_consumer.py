import unittest
from unittest.mock import Mock, patch
from opensearch_loader.merge_consumer import MergeConsumer

class MergeConsumerTests(unittest.TestCase):
    @patch('opensearch_loader.merge_consumer.OpenSearchClient')
    def test_only_completion_writes_and_failure_stays_failed(self, client):
        consumer = MergeConsumer({}, 4096)
        consumer.call('bulk_upsert', 'a', [{'id':'1','x':1}], 'id')
        consumer.call('bulk_update', 'a', [{'id':'1','x':2}], 'id')
        client.return_value.client.bulk.assert_not_called()
        with patch('opensearchpy.helpers.bulk', side_effect=RuntimeError('write failed')):
            with self.assertRaisesRegex(RuntimeError,'write failed'):
                consumer.call('complete','a')
        with self.assertRaisesRegex(RuntimeError,'previously failed'):
            consumer.call('complete','a')

    @patch('opensearch_loader.merge_consumer.OpenSearchClient')
    def test_nested_merge_and_completion_releases_state(self, client):
        consumer = MergeConsumer({}, 4096)
        consumer.call('bulk_upsert','a',[{'id':'1','obj':{'a':1,'b':2}}],'id')
        consumer.call('bulk_update','a',[{'id':'1','obj':{'a':3}}],'id')
        actions=[]
        def bulk(_, source, **kwargs):
            actions.extend(source)
            return len(actions), []
        with patch('opensearchpy.helpers.bulk',side_effect=bulk):
            result=consumer.call('complete','a')
        self.assertEqual(result['operations'],1)
        self.assertEqual(actions[0]['_source']['obj'],{'a':3,'b':2})
        self.assertNotIn('a',consumer.states)
        with self.assertRaisesRegex(RuntimeError,'after index completion'):
            consumer.call('bulk_update','a',[{'id':'1'}],'id')

    @patch('opensearch_loader.merge_consumer.OpenSearchClient')
    @patch('opensearch_loader.merge_consumer.rss_bytes',return_value=2*1024**3)
    def test_memory_limit(self, rss, client):
        consumer=MergeConsumer({},1024)
        with self.assertRaises(MemoryError):
            consumer.call('bulk_upsert','a',[{'id':'1'}],'id')

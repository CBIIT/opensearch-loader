import unittest
from unittest.mock import Mock
from opensearch_loader.loader import Loader

class CompletionTests(unittest.TestCase):
    def loader(self):
        loader = object.__new__(Loader)
        class Writer:
            complete = Mock()
            drain = Mock()
        loader._shared_writer = Writer()
        loader.opensearch = object()
        loader._process_index_serial = Mock(return_value=100)
        return loader

    def test_completion_after_success(self):
        loader = self.loader()
        original = loader.opensearch
        self.assertEqual(loader._process_index({'index_name':'test'}),100)
        loader._shared_writer.complete.assert_called_once_with(loader._shared_writer, 'test')
        self.assertIs(loader.opensearch,original)

    def test_no_completion_after_query_failure(self):
        loader = self.loader()
        original = loader.opensearch
        loader._process_index_serial.side_effect = RuntimeError('query failed')
        with self.assertRaisesRegex(RuntimeError,'query failed'):
            loader._process_index({'index_name':'test'})
        loader._shared_writer.complete.assert_not_called()
        self.assertIs(loader.opensearch,original)

import importlib.util
from pathlib import Path
import unittest
from unittest.mock import Mock

spec = importlib.util.spec_from_file_location('merge_transport', Path(__file__).resolve().parents[1]/'opensearch_loader/kafka_merge.py')
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class MergeTests(unittest.TestCase):
    def test_about_pages_keep_original_ids_and_sources(self):
        writer = object.__new__(module.KafkaWrites)
        writer.delegate = Mock()
        writer.upsert_pages('about', [('intro', {'title': 'Introduction'})])
        writer.delegate.upsert_document.assert_called_once_with('about', 'intro', {'title': 'Introduction'})

    def test_preserves_partial_update_semantics(self):
        state = module.Documents()
        original = {'id': 'a', 'obj': {'left': 1, 'right': 2}, 'list': [1, 2], 'null': 1}
        state.apply('bulk_upsert', [original], 'id')
        state.apply('bulk_update', [{'id': 'a', 'obj': {'left': 3}, 'list': [3], 'null': None}], 'id')
        self.assertEqual(state.docs['a'], {'id': 'a', 'obj': {'left': 3, 'right': 2}, 'list': [3], 'null': None})
        self.assertEqual(original['obj']['left'], 1)

    def test_missing_initial_is_not_created_and_initial_replaces(self):
        state = module.Documents()
        state.apply('bulk_update', [{'id': 'missing', 'x': 1}], 'id')
        self.assertEqual(state.docs, {})
        state.apply('bulk_upsert', [{'id': 'a', 'old': 1}], 'id')
        state.apply('bulk_upsert', [{'id': 'a', 'new': 2}], 'id')
        self.assertEqual(state.docs['a'], {'id': 'a', 'new': 2})


if __name__ == '__main__':
    unittest.main()

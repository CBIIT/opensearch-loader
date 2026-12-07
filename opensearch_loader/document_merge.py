"""Shared partial-document merge semantics and process RSS measurement."""
import copy
import resource
import sys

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


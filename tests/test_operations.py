import json
import tempfile
import unittest
from pathlib import Path

from leadercourt import availability, lease, mirror, plan, retention, store, takeover


class OperationalTests(unittest.TestCase):
    def setUp(self):
        self.work = tempfile.TemporaryDirectory()
        self.addCleanup(self.work.cleanup)
        self.path = Path(self.work.name) / 'events.sqlite'
        self.db = store.connect(self.path)
        self.addCleanup(self.db.close)
        self.apply('lease_normal', lease)
        self.apply('plan_normal', plan)

    def apply(self, file, default):
        source = Path(__file__).resolve().parents[1] / 'fixtures' / (file + '.json')
        return [({'takeover': takeover}.get(event.get('subsystem'), default)).run(self.db, event)
                for event in json.loads(source.read_text(encoding='utf-8'))]

    def test_budget_counts_overlap_once(self):
        result = self.apply('availability_examples', availability)
        self.assertEqual(result[-1], {'decision': 'budget_exhausted', 'unavailable': 9, 'remaining': 0})
        self.assertTrue(store.replay(self.path)['verified'])

    def test_mirror_keeps_active_layer_and_deduplicates(self):
        result = self.apply('mirror_examples', mirror)
        self.assertEqual([record['decision'] for record in result], ['node_registered', 'layer_fetched',
            'cache_hit', 'pinned', 'eviction_denied', 'cache_full', 'unpinned', 'evicted'])
        self.assertTrue(store.replay(self.path)['verified'])

    def test_packet_preserves_sources_and_charges_bytes_once(self):
        result = self.apply('retention_examples', retention)
        self.assertEqual(result[2]['decision'], 'already_retained')
        self.assertEqual([item['event_id'] for item in result[-1]['items']], ['elect-1', 'send-1'])
        self.assertEqual(result[-1]['bytes'], result[1]['bytes'] + result[3]['bytes'])
        self.assertTrue(store.replay(self.path)['verified'])

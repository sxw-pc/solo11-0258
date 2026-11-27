import json
import tempfile
import unittest
from pathlib import Path

from leadercourt import availability, lease, plan, mirror, retention, store, takeover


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

    def availability(self, command, default=availability):
        if not hasattr(self, 'counter'):
            self.counter = 0
        self.counter += 1
        if 'event_id' not in command:
            command = dict(command, event_id='test-%d-%s' % (
                self.counter, command.get('id', command['op'])))
        return default.run(self.db, command)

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

    def test_protocols_diverge_on_established_batch(self):
        result = self.apply('availability_protocol_examples', availability)
        client = next(item for item in result if item.get('audit') == 'settle-client')
        interval = next(item for item in result if item.get('audit') == 'settle-interval')
        self.assertEqual(client['demand'], 12)
        self.assertEqual(client['covered'], 6)
        self.assertEqual(client['unavailable'], 6)
        self.assertEqual(client['remaining'], 6)
        self.assertEqual(client['batches'][0]['reasons'], ['no_reconnect_receipt'])
        self.assertEqual(client['batches'][0]['paths'], ['A'])
        self.assertEqual(interval['demand'], 12)
        self.assertEqual(interval['covered'], 12)
        self.assertEqual(interval['unavailable'], 0)
        self.assertEqual(interval['remaining'], 12)
        self.assertEqual(interval['batches'][0]['reasons'], ['served'])
        self.assertEqual([segment['paths'] for segment in interval['batches'][0]['segments']],
                         [['A'], ['B']])
        audit = result[-1]
        self.assertEqual(audit['decision'], 'audit_available')
        self.assertEqual(audit['result']['covered'], 6)
        self.assertEqual(audit['result']['unavailable'], 6)
        self.assertEqual(audit['coverage'][0]['evidence'],
                         'probe-first-half,probe-second-half')
        self.assertTrue(store.replay(self.path)['verified'])

    def test_late_reconnect_and_capacity_bottleneck_are_named(self):
        result = self.apply('availability_boundary_examples', availability)
        client = next(item for item in result if item.get('audit') == 'boundary-client')
        interval = next(item for item in result if item.get('audit') == 'boundary-interval')
        self.assertEqual(client['unavailable'], 18)
        self.assertEqual(client['remaining'], 0)
        established = next(b for b in client['batches'] if b['batch'] == 'boundary-established')
        only_b = next(b for b in client['batches'] if b['batch'] == 'boundary-b-only')
        self.assertEqual(established['reasons'], ['no_reconnect_receipt'])
        self.assertEqual([(s['start'], s['end'], s['served'], s['reason'])
                          for s in established['segments']],
                         [(0, 6, 1, 'served'), (6, 9, 0, 'no_reconnect_receipt'),
                          (9, 12, 1, 'served')])
        self.assertEqual(only_b['reasons'], ['capacity_short', 'unproven_path'])
        self.assertEqual([(s['start'], s['end'], s['served'], s['reason'])
                          for s in only_b['segments']],
                         [(0, 6, 0, 'unproven_path'), (6, 9, 2, 'served'),
                          (9, 12, 1, 'capacity_short')])
        self.assertEqual(interval['unavailable'], 18)
        self.assertEqual(paths := [segment['paths'] for segment
                                   in interval['batches'][0]['segments']], [['A-local'], ['B-local']])
        self.assertEqual(interval['batches'][0]['voltime'], 12)
        for audit_id in ('boundary-client', 'boundary-interval'):
            audit = self.availability({'op': 'audit', 'id': audit_id})
            self.assertEqual(audit['decision'], 'audit_available')
            self.assertEqual(audit['result']['covered'], 18)
        self.assertTrue(store.replay(self.path)['verified'])

    def test_same_named_path_in_other_domain_is_not_evidence(self):
        lease.run(self.db, {'op': 'domain', 'event_id': 'split-b', 'id': 'domain-b',
                            'generation': 1, 'members': ['svc-b']})
        self.availability({'op': 'budget', 'id': 'b', 'domain': 'domain-a', 'start': 0, 'end': 4,
                  'allowance': 4})
        self.availability({'op': 'path', 'id': 'a-shared', 'domain': 'domain-a', 'name': 'shared',
                  'capacity': 2})
        self.availability({'op': 'path', 'id': 'b-shared', 'domain': 'domain-b', 'name': 'shared',
                  'capacity': 8})
        self.availability({'op': 'batch', 'id': 'batch', 'budget': 'b', 'sessions': 4,
                  'start': 0, 'end': 4, 'paths': ['shared']})
        self.availability({'op': 'probe', 'id': 'cross', 'budget': 'b', 'path': 'shared',
                  'start': 0, 'end': 4, 'result': 'available'})
        result = self.availability({'op': 'assess', 'id': 'a1', 'budget': 'b', 'protocol': 'client'})
        self.assertEqual(result['covered'], 8)
        self.assertEqual(result['batches'][0]['segments'][0]['served'], 2)
        self.assertEqual(result['batches'][0]['reasons'], ['capacity_short'])

    def test_verified_receipt_marks_affected_batch_but_audit_survives(self):
        self.availability({'op': 'budget', 'id': 'b', 'domain': 'domain-a', 'start': 0, 'end': 6,
                  'allowance': 6})
        self.availability({'op': 'path', 'id': 'p', 'domain': 'domain-a', 'name': 'recovery',
                  'capacity': 1})
        self.availability({'op': 'batch', 'id': 'batch', 'budget': 'b', 'sessions': 1,
                  'start': 0, 'end': 6, 'paths': ['recovery']})
        self.availability({'op': 'probe', 'id': 'proof', 'budget': 'b', 'path': 'recovery',
                  'step': 'step-1', 'start': 0, 'end': 6})
        pending = self.availability({'op': 'assess', 'id': 'before', 'budget': 'b', 'protocol': 'client'})
        self.assertEqual(pending['covered'], 0)
        self.assertEqual(pending['batches'][0]['reasons'], ['unproven_path'])
        receipt = takeover.run(self.db, {'op': 'receipt', 'event_id': 'late-proof',
            'id': 'late-proof', 'step': 'step-1', 'term': 1,
            'token': 'domain-a:1:external-slot-a', 'effect': 'applied'})
        self.assertEqual(receipt['decision'], 'effect_confirmed')
        audit = self.availability({'op': 'audit', 'id': 'before'})
        self.assertEqual(audit['result']['covered'], 0)
        self.assertEqual(audit['affected'], [{'batch': 'batch', 'evidence': 'proof'}])
        self.assertEqual(audit['marks'][0]['receipt'], 'late-proof')
        self.assertEqual(audit['marks'][0]['batches'],
                         [{'assessment': 'before', 'batch': 'batch'}])
        after = self.availability({'op': 'assess', 'id': 'after', 'budget': 'b', 'protocol': 'client'})
        self.assertEqual(after['covered'], 6)
        self.assertEqual(after['batches'][0]['reasons'], ['served'])
        self.assertTrue(store.replay(self.path)['verified'])

    def test_probe_cannot_prove_outside_its_interval(self):
        self.availability({'op': 'budget', 'id': 'b', 'domain': 'domain-a', 'start': 0, 'end': 10,
                  'allowance': 10})
        self.availability({'op': 'path', 'id': 'p', 'domain': 'domain-a', 'name': 'A', 'capacity': 1})
        self.availability({'op': 'batch', 'id': 'batch', 'budget': 'b', 'sessions': 1,
                  'start': 0, 'end': 10, 'paths': ['A']})
        self.availability({'op': 'probe', 'id': 'early', 'budget': 'b', 'path': 'A',
                  'start': 0, 'end': 2, 'result': 'available'})
        result = self.availability({'op': 'assess', 'id': 'a1', 'budget': 'b', 'protocol': 'interval'})
        self.assertEqual(result['covered'], 2)
        self.assertEqual(result['unavailable'], 8)
        self.assertEqual([s['reason'] for s in result['batches'][0]['segments']],
                         ['served', 'unproven_path'])

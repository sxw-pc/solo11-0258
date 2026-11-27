import json
import tempfile
import unittest
from pathlib import Path

from leadercourt import lease, plan, retention, store, takeover

ROOT = Path(__file__).resolve().parents[1]
LOG = 'retention_review_log.json'
X, Y = 'dispatch-x', 'dispatch-y'
TARGETS = [{'event': X, 'priority': 1}, {'event': Y, 'priority': 2}]
# One budget for every scenario.  It admits the empty-mode proof of X plus
# Y's missing-evidence record, and the handoff two-proof, while the raw log
# alone can never certify Y (no completeness scope exists for its gap).
CAPACITY = 2500


def _route(event):
    if event.get('subsystem') == 'takeover' or event['op'] == 'receipt':
        return takeover.run
    if event['op'] in ('domain', 'elect', 'heartbeat', 'fence'):
        return lease.run
    return plan.run


class ReviewPacketTests(unittest.TestCase):
    def setUp(self):
        self.work = tempfile.TemporaryDirectory()
        self.addCleanup(self.work.cleanup)
        self.path = Path(self.work.name) / 'review.sqlite'
        self.db = store.connect(self.path)
        self.addCleanup(self.db.close)
        for event in json.loads((ROOT / 'fixtures' / LOG).read_text(encoding='utf-8')):
            _route(event)(self.db, event)
        # Ground truth: both dispatches rejected for unconfirmed predecessors.
        self.assertEqual(
            store.one(self.db, "SELECT result FROM events WHERE event_id=?", (X,))['result'],
            json.dumps({'decision': 'predecessor_unconfirmed'}, sort_keys=True))
        self.assertEqual(
            store.one(self.db, "SELECT result FROM events WHERE event_id=?", (Y,))['result'],
            json.dumps({'decision': 'predecessor_unconfirmed'}, sort_keys=True))

    def _open(self, packet, mode=retention.EMPTY):
        self.assertEqual(retention.run(self.db, {
            'op': 'open', 'event_id': packet + '-open', 'id': packet,
            'capacity': CAPACITY, 'mode': mode})['decision'], 'packet_open')

    def _review(self, packet):
        return retention.run(self.db, {'op': 'review', 'event_id': packet + '-review',
                                       'packet': packet, 'targets': TARGETS})

    def _verify(self, packet):
        return retention.run(self.db, {'op': 'verify', 'event_id': packet + '-verify',
                                       'packet': packet})

    def _inspect(self, packet):
        return retention.run(self.db, {'op': 'inspect', 'event_id': packet + '-inspect',
                                       'packet': packet})

    def _by_target(self, reviews):
        return {r['target_event']: r for r in reviews}

    def test_raw_log_replay_matches_fact_table(self):
        # store.replay is the factual reference: packet machinery must not
        # diverge from the original event order and replay.
        self.assertTrue(store.replay(self.path)['verified'])

    def test_empty_mode_certifies_one_and_names_the_other_gap(self):
        self._open('empty-packet')
        out = self._review('empty-packet')
        self.assertEqual(out['decision'], 'reviews_planned')
        reviews = self._by_target(out['reviews'])
        self.assertEqual(reviews[X]['verdict'], 'verified')
        self.assertEqual(reviews[X]['decision'], 'predecessor_unconfirmed')
        self.assertEqual(reviews[X]['basis_code'], 'predecessor_not_confirmed')
        # Y replays the same denial but cannot be certified without a scope.
        self.assertEqual(reviews[Y]['verdict'], 'evidence_missing')
        self.assertEqual(reviews[Y]['decision'], 'predecessor_unconfirmed')
        self.assertTrue(any(g['reason'] == 'confirmation_absence_unproven'
                            and g.get('step') == 'step-b'
                            for g in reviews[Y]['missing']))
        verify = self._verify('empty-packet')
        self.assertTrue(verify['consistent'])
        inspect = self._inspect('empty-packet')
        self.assertLessEqual(inspect['bytes'], CAPACITY)
        # Only original events are carried in empty mode.
        self.assertEqual(inspect['handoffs'], [])

    def test_absent_predecessor_is_distinct_from_unconfirmed_one(self):
        # Two different evidence stories must never share one representation:
        #  - predecessor exists but is not confirmed -> predecessor_not_confirmed
        #  - a handoff scope certifies the predecessor is genuinely absent
        #    within its coverage                          -> predecessor_absent
        # The absent story is only expressible with an explicit scope; raw
        # truncation that merely hides the creation event is evidence_missing.
        packet = 'absent-packet'
        retention.run(self.db, {'op': 'open', 'event_id': 'o', 'id': packet,
                                'capacity': 10 ** 9, 'mode': retention.HANDOFF})
        handoff = {'id': 'handoff-absent', 'at': 12, 'source': 'controller-b',
                   'covers': [
                       # Target step attested present with its dependency edge;
                       # the predecessor itself is attested absent.
                       {'kind': 'action_step', 'plan': 'plan-a',
                        'step': 'step-b-next', 'depends': 'step-b',
                        'present': True},
                       {'kind': 'action_step', 'plan': 'plan-a',
                        'step': 'step-b', 'present': False}]}
        retention.run(self.db, {'op': 'register_handoff', 'event_id': 'h',
                                'packet': packet, 'handoff': handoff})
        # No raw event creating step-b is retained, so present=false is the
        # sole, internally consistent statement about that predecessor.
        for event_id in ('domain-1', 'elect-1', 'desired-1', 'plan-1',
                         'dispatch-y'):
            self.assertEqual(retention.run(self.db, {
                'op': 'keep', 'event_id': 'keep-' + event_id,
                'packet': packet, 'event': event_id})['decision'], 'event_retained')
        out = retention.run(self.db, {'op': 'review', 'event_id': 'r',
                                      'packet': packet, 'target': Y})
        review = out['reviews'][0]
        self.assertEqual(review['verdict'], 'verified')
        self.assertEqual(review['decision'], 'predecessor_unconfirmed')
        self.assertEqual(review['basis_code'], 'predecessor_absent')
        self.assertNotEqual(review['basis_code'], 'predecessor_not_confirmed')
        self.assertTrue(retention.run(self.db, {
            'op': 'verify', 'event_id': 'v', 'packet': packet})['consistent'])

    def test_absent_scope_contradicting_retained_creation_is_conflict(self):
        # A present=false handoff must not override a retained raw event that
        # actually creates the step: the contradiction is surfaced, not hidden.
        packet = 'conflict-packet'
        retention.run(self.db, {'op': 'open', 'event_id': 'o', 'id': packet,
                                'capacity': 10 ** 9, 'mode': retention.HANDOFF})
        retention.run(self.db, {'op': 'register_handoff', 'event_id': 'h',
                                'packet': packet, 'handoff': {
                                    'id': 'h-contradict', 'at': 12,
                                    'source': 'controller-b', 'covers': [
                                        {'kind': 'action_step', 'plan': 'plan-a',
                                         'step': 'step-b', 'present': False}]}})
        # Retain a chain that reconstructs step-b so the present=false scope
        # directly contradicts a row the raw events materialise.
        for event_id in ('domain-1', 'elect-1', 'desired-1', 'plan-1',
                         'step-b-1', 'step-b-2', 'dispatch-y'):
            retention.run(self.db, {'op': 'keep', 'event_id': 'k-' + event_id,
                                    'packet': packet, 'event': event_id})
        retention.run(self.db, {'op': 'review', 'event_id': 'r',
                                'packet': packet, 'target': Y})
        # The packet-only review reconstructs step-b from the retained raw
        # creation event and then meets the present=false handoff head-on.
        verify = retention.run(self.db, {'op': 'verify', 'event_id': 'v',
                                         'packet': packet})
        y_result = next(r for r in verify['reviews']
                        if r.get('target_event') == Y)
        self.assertEqual(y_result['derived_verdict'], 'evidence_conflict')
        self.assertFalse(verify['consistent'])

    def test_truncated_raw_log_alone_never_claims_absence(self):
        # Dropping the predecessor creation event without any scope cannot be
        # certified: the reviewer must see evidence_missing, not a denial.
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        cut = store.connect(Path(tmp.name) / 'cut.sqlite')
        self.addCleanup(cut.close)
        for event in json.loads((ROOT / 'fixtures' / LOG).read_text(encoding='utf-8')):
            if event['event_id'] == 'step-b-1':
                continue
            _route(event)(cut, event)
        retention.run(cut, {'op': 'open', 'event_id': 'o', 'id': 'p',
                            'capacity': 10 ** 9, 'mode': retention.EMPTY})
        review = retention.run(cut, {'op': 'review', 'event_id': 'r',
                                     'packet': 'p', 'target': Y})['reviews'][0]
        self.assertEqual(review['verdict'], 'evidence_missing')
        self.assertNotEqual(review['verdict'], 'verified')

    def test_handoff_scope_certifies_both_rejections(self):
        self._open('handoff-packet', retention.HANDOFF)
        handoff = {'id': 'handoff-full', 'at': 12, 'source': 'controller-b',
                   'covers': [
                       {'kind': 'action_step', 'plan': 'plan-a',
                        'step': 'step-a', 'present': True},
                       {'kind': 'action_step', 'plan': 'plan-a',
                        'step': 'step-b', 'present': True}]}
        self.assertEqual(retention.run(self.db, {
            'op': 'register_handoff', 'event_id': 'h-register',
            'packet': 'handoff-packet', 'handoff': handoff})['decision'],
            'handoff_registered')
        reviews = self._by_target(self._review('handoff-packet')['reviews'])
        for target in (X, Y):
            self.assertEqual(reviews[target]['verdict'], 'verified')
            self.assertEqual(reviews[target]['decision'], 'predecessor_unconfirmed')
            self.assertEqual(reviews[target]['basis_code'], 'predecessor_not_confirmed')
            self.assertEqual(reviews[target]['missing'], [])
        self.assertTrue(self._verify('handoff-packet')['consistent'])
        inspect = self._inspect('handoff-packet')
        self.assertLessEqual(inspect['bytes'], CAPACITY)
        # The same goal-version events are shared: setup events appear once.
        ids = [item['event_id'] for item in inspect['items']]
        self.assertEqual(len(ids), len(set(ids)))
        self.assertIn('plan-1', ids)

    def test_handoff_without_y_coverage_marks_y_missing(self):
        self._open('partial-handoff', retention.HANDOFF)
        handoff = {'id': 'handoff-no-y', 'at': 12, 'source': 'controller-b',
                   'covers': [{'kind': 'action_step', 'plan': 'plan-a',
                               'step': 'step-a', 'present': True}]}
        retention.run(self.db, {'op': 'register_handoff', 'event_id': 'h-register',
                                'packet': 'partial-handoff', 'handoff': handoff})
        reviews = self._by_target(self._review('partial-handoff')['reviews'])
        self.assertEqual(reviews[X]['verdict'], 'verified')
        # The handoff only proves absence inside its declared coverage.
        self.assertEqual(reviews[Y]['verdict'], 'evidence_missing')
        self.assertTrue(any(g.get('step') == 'step-b' for g in reviews[Y]['missing']))
        self.assertTrue(self._verify('partial-handoff')['consistent'])

    def test_late_receipt_does_not_change_earlier_review(self):
        # The applied receipt for step-b enters the log after Y; the Y review
        # at at=12 must still be predecessor_unconfirmed.  The isolated
        # replay must ignore events whose seq is later than the review point.
        seq_y = store.one(self.db, "SELECT seq FROM events WHERE event_id=?", (Y,))['seq']
        seq_receipt = store.one(self.db,
            "SELECT seq FROM events WHERE event_id='late-b-receipt'")['seq']
        self.assertLess(seq_y, seq_receipt)
        retention.run(self.db, {'op': 'open', 'event_id': 'o',
                                'id': 'late-packet', 'capacity': 10 ** 9,
                                'mode': retention.HANDOFF})
        retention.run(self.db, {'op': 'register_handoff', 'event_id': 'h',
                                'packet': 'late-packet', 'handoff': {
                                    'id': 'h', 'at': 12, 'source': 'controller-b',
                                    'covers': [
                                        {'kind': 'action_step', 'plan': 'plan-a',
                                         'step': 'step-a', 'present': True},
                                        {'kind': 'action_step', 'plan': 'plan-a',
                                         'step': 'step-b', 'present': True}]}})
        reviews = self._by_target(self._review('late-packet')['reviews'])
        self.assertEqual(reviews[Y]['verdict'], 'verified')
        self.assertEqual(reviews[Y]['basis_code'], 'predecessor_not_confirmed')
        # Now force the late receipt into the same packet and confirm the
        # packet-side verify still excludes it when re-deriving Y.
        self.assertEqual(retention.run(self.db, {
            'op': 'keep', 'event_id': 'keep-late',
            'packet': 'late-packet', 'event': 'late-b-receipt'})['decision'],
            'event_retained')
        verify = self._verify('late-packet')
        y_result = next(r for r in verify['reviews'] if r['target_event'] == Y)
        self.assertTrue(y_result['consistent'])
        self.assertEqual(y_result['derived_basis'], 'predecessor_not_confirmed')

    def test_empty_packet_rejects_handoff_registration(self):
        self._open('strict-empty')
        result = retention.run(self.db, {'op': 'register_handoff',
                                         'event_id': 'denied-h',
                                         'packet': 'strict-empty', 'handoff': {
                                             'id': 'h', 'at': 12, 'source': 's',
                                             'covers': [{'kind': 'action_step',
                                                         'plan': 'plan-a',
                                                         'step': 'step-b'}]}})
        self.assertEqual(result['decision'], 'handoff_not_approved')

    def test_invalid_handoff_scope_rejected(self):
        self._open('bad-scope', retention.HANDOFF)
        result = retention.run(self.db, {'op': 'register_handoff',
                                         'event_id': 'bad-h', 'packet': 'bad-scope',
                                         'handoff': {'id': 'h', 'at': 12, 'source': 's',
                                                     'covers': []}})
        self.assertEqual(result['decision'], 'invalid_handoff_scope')

    def test_byte_accounting_covers_every_committed_record(self):
        self._open('accounting', retention.HANDOFF)
        retention.run(self.db, {'op': 'register_handoff', 'event_id': 'h',
                                'packet': 'accounting', 'handoff': {
                                    'id': 'h', 'at': 12, 'source': 'controller-b',
                                    'covers': [
                                        {'kind': 'action_step', 'plan': 'plan-a',
                                         'step': 'step-a', 'present': True},
                                        {'kind': 'action_step', 'plan': 'plan-a',
                                         'step': 'step-b', 'present': True}]}})
        self._review('accounting')
        inspect = self._inspect('accounting')
        totals = self.db.execute(
            "SELECT (SELECT COALESCE(SUM(size),0) FROM retention_items WHERE packet='accounting')"
            "+(SELECT COALESCE(SUM(size),0) FROM retention_handoffs WHERE packet='accounting')"
            "+(SELECT COALESCE(SUM(size),0) FROM retention_reviews WHERE packet='accounting')"
        ).fetchone()[0]
        self.assertEqual(totals, inspect['bytes'])
        # Item sizes equal the actual stored payload+result UTF-8 bytes.
        for item in inspect['items']:
            row = store.one(self.db,
                'SELECT payload,result FROM events WHERE event_id=?', (item['event_id'],))
            self.assertEqual(item['size'],
                             len(row['payload'].encode('utf-8'))
                             + len(row['result'].encode('utf-8')))

    def test_priority_selects_when_capacity_cannot_fit_both_proofs(self):
        # A tight budget admits X's full proof but not Y's: priority 1 wins
        # and Y is explicitly listed as evidence_missing.
        packet = 'priority-packet'
        retention.run(self.db, {'op': 'open', 'event_id': 'o', 'id': packet,
                                'capacity': 2200, 'mode': retention.EMPTY})
        reviews = self._by_target(retention.run(self.db, {
            'op': 'review', 'event_id': 'r', 'packet': packet,
            'targets': [{'event': Y, 'priority': 2}, {'event': X, 'priority': 1}]
        })['reviews'])
        self.assertEqual(reviews[X]['verdict'], 'verified')
        self.assertEqual(reviews[Y]['verdict'], 'evidence_missing')
        self.assertTrue(reviews[Y]['missing'])

    def test_original_events_remain_queryable_and_unchanged(self):
        self._open('orig')
        self._review('orig')
        original = store.many(self.db, 'SELECT event_id,payload,result FROM events ORDER BY seq')
        fixture = json.loads((ROOT / 'fixtures' / LOG).read_text(encoding='utf-8'))
        self.assertEqual([row['event_id'] for row in original
                          if row['event_id'] in {e['event_id'] for e in fixture}],
                         [e['event_id'] for e in fixture])
        # Retained copies are byte-identical to the source events.
        for item in self._inspect('orig')['items']:
            row = store.one(self.db, 'SELECT payload,result FROM events WHERE event_id=?',
                            (item['event_id'],))
            self.assertEqual(item['size'],
                             len(row['payload'].encode()) + len(row['result'].encode()))


if __name__ == '__main__':
    unittest.main()

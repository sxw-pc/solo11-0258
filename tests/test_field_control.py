import json
import tempfile
import unittest
from pathlib import Path

from leadercourt import field_control as fc
from leadercourt import lease, plan, store, takeover

ROOT = Path(__file__).resolve().parents[1]
DOMAIN, RESOURCE = 'domain-a', 'svc-a'
LEGACY, ISOLATED = 'sidecar-legacy', 'sidecar-isolated'
STEP, TERM1, TOKEN = 'step-1', 1, 'domain-a:1:external-slot-a'


class FieldControlTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'field.sqlite'
        self.db = store.connect(self.path)
        self.addCleanup(self.db.close)
        for fixture, module in (('lease_normal', lease), ('plan_normal', plan)):
            for event in json.loads((ROOT / 'fixtures' / (fixture + '.json')).read_text(encoding='utf8')):
                module.run(self.db, event)
        # The same input as the brief: the switch starts at (False, True).
        self.fc_run('reg-leg', {'op': 'executor', 'id': LEGACY, 'kind': 'legacy-sidecar'})
        self.fc_run('ent', {'op': 'entity', 'id': 'ent', 'executor': LEGACY,
                         'domain': DOMAIN, 'resource': RESOURCE, 'at': 6})

    def fc_run(self, eid, cmd):
        return fc.run(self.db, dict(cmd, event_id=eid))

    def snapshot(self):
        n = getattr(self, '_snap_n', 0) + 1
        self._snap_n = n
        return self.fc_run(f'snap-{self.id()}-{n}', {'op': 'snapshot', 'domain': DOMAIN, 'resource': RESOURCE})

    def elect_business(self, holder='business-controller'):
        self.assertEqual(lease.run(self.db, {'op': 'elect', 'event_id': 'elect-biz', 'domain': DOMAIN,
                                             'term': 2, 'holder': holder, 'at': 21, 'until': 40})['decision'],
                         'elected')

    def enqueue_serve(self, eid, executor=LEGACY):
        return self.fc_run(eid, {'op': 'enqueue', 'id': eid, 'executor': executor, 'domain': DOMAIN,
                              'resource': RESOURCE, 'step': STEP, 'term': TERM1, 'token': TOKEN, 'mode': 'serve'})

    def test_initial_tuple_and_combined_authorization_keeps_legacy_working(self):
        self.assertEqual(self.snapshot()['tuple'], [False, True])
        out = self.fc_run('combined', {'op': 'handoff', 'id': 'combined', 'domain': DOMAIN,
                                    'resource': RESOURCE, 'strategy': 'combined',
                                    'holder': 'controller-a', 'at': 12})
        self.assertEqual(out['decision'], 'combined_retained')
        # Business team gets no independent admit grant.
        denied = self.fc_run('biz-denied', {'op': 'write', 'id': 'biz-denied', 'domain': DOMAIN,
                                         'resource': RESOURCE, 'holder': 'business-controller',
                                         'admit': True, 'at': 13})
        self.assertEqual(denied['decision'], 'field_control_denied')
        # The old holistic (True, False) write still goes through end to end.
        self.assertEqual(self.enqueue_serve('q1')['decision'], 'legacy_queued')
        applied = self.fc_run('apply1', {'op': 'apply', 'id': 'apply1', 'executor': LEGACY, 'at': 14})
        self.assertEqual(applied['decision'], 'applied')
        self.assertEqual(self.snapshot()['tuple'], [True, False])
        self.assertEqual(self.fc_run('biz-denied-2', {'op': 'write', 'id': 'biz-denied-2',
                                                   'domain': DOMAIN, 'resource': RESOURCE,
                                                   'holder': 'business-controller',
                                                   'admit': False, 'at': 15})['decision'],
                         'field_control_denied')

    def test_stale_plan_keeps_queued_write_dangerous_until_boundary_proven(self):
        # A newer desired revision arrives after the old action was dispatched:
        # plan.py marks the plan stale, but the sidecar queue is real.
        self.assertEqual(plan.run(self.db, {'op': 'desired', 'event_id': 'd2', 'id': 'revision-2',
                                            'domain': DOMAIN, 'resource': RESOURCE, 'generation': 2,
                                            'digest': 'digest-v2'})['decision'], 'desired_recorded')
        self.assertEqual(store.one(self.db, "SELECT state FROM action_plans WHERE id='plan-a'")['state'],
                         'stale')
        # The stale plan must not be treated as the executor having stopped.
        self.assertEqual(self.enqueue_serve('q-stale')['decision'], 'legacy_queued')
        self.elect_business()
        blocked = self.fc_run('handoff-wait', {'op': 'handoff', 'id': 'handoff-wait', 'domain': DOMAIN,
                                            'resource': RESOURCE, 'strategy': 'drain-wait',
                                            'holder': 'business-controller', 'at': 22})
        self.assertEqual(blocked['decision'], 'boundary_unproven')
        self.assertEqual(blocked['queued'], 1)
        # No independent control may be promised while the overwrite is possible.
        self.assertEqual(self.fc_run('biz-blocked', {'op': 'write', 'id': 'biz-blocked', 'domain': DOMAIN,
                                                   'resource': RESOURCE,
                                                   'holder': 'business-controller', 'admit': True,
                                                   'at': 23})['decision'], 'field_control_denied')
        # Prove the execution boundary through the durable coordination cursor.
        self.fc_run('apply-stale', {'op': 'apply', 'id': 'apply-stale', 'executor': LEGACY, 'at': 24})
        probe = self.fc_run('probe-1', {'op': 'probe', 'id': 'probe-1', 'executor': LEGACY})
        self.assertEqual(probe['queued'], 0)
        ok = self.fc_run('handoff-ok', {'op': 'handoff', 'id': 'handoff-ok', 'domain': DOMAIN,
                                     'resource': RESOURCE, 'strategy': 'drain-wait',
                                     'holder': 'business-controller', 'at': 25})
        self.assertEqual(ok['decision'], 'admit_delivered_boundary')
        self.assertEqual(self.fc_run('biz-ok', {'op': 'write', 'id': 'biz-ok', 'domain': DOMAIN,
                                             'resource': RESOURCE, 'holder': 'business-controller',
                                             'admit': True, 'at': 26})['decision'], 'field_written')

    def test_generic_applied_receipt_never_grants_both_fields(self):
        self.enqueue_serve('q-r')
        self.fc_run('apply-r', {'op': 'apply', 'id': 'apply-r', 'executor': LEGACY, 'at': 9})
        # takeover.receipt keeps the source behavior: term/token evidence only,
        # no check of the object's current goal or field grants.
        receipt = takeover.run(self.db, {'op': 'receipt', 'event_id': 'rcpt', 'id': 'rcpt',
                                         'step': STEP, 'term': TERM1, 'token': TOKEN,
                                         'effect': 'applied'})
        self.assertEqual(receipt['decision'], 'effect_confirmed')
        # The old receipt alone cannot hand over admit: still no business grant.
        self.assertEqual(self.fc_run('biz-no', {'op': 'write', 'id': 'biz-no', 'domain': DOMAIN,
                                             'resource': RESOURCE,
                                             'holder': 'business-controller', 'admit': True,
                                             'at': 16})['decision'], 'field_control_denied')
        self.elect_business()
        self.fc_run('handoff-r', {'op': 'handoff', 'id': 'handoff-r', 'domain': DOMAIN,
                               'resource': RESOURCE, 'strategy': 'drain-wait',
                               'holder': 'business-controller', 'at': 22})
        # A second, identical-looking legacy mode write after the transfer must
        # not rewrite the field the business now controls.
        self.enqueue_serve('q-r2')
        applied = self.fc_run('apply-r2', {'op': 'apply', 'id': 'apply-r2', 'executor': LEGACY, 'at': 26})
        self.assertTrue(applied['filtered'])
        # The source receipt path only admits evidence while the step is still
        # dispatched: a duplicate generic receipt after confirmation is rejected,
        # which likewise changes no grant.  The field verdict rests on grants,
        # never on receipts.
        self.assertEqual(takeover.run(self.db, {'op': 'receipt', 'event_id': 'rcpt-late',
                                                'id': 'rcpt-late', 'step': STEP, 'term': TERM1,
                                                'token': TOKEN, 'effect': 'applied'})['decision'],
                         'receipt_rejected')
        self.assertEqual(self.snapshot()['controllers']['admit'], 'business-controller')
        self.assertEqual(self.snapshot()['tuple'], [True, False])

    def test_legacy_reread_rewrite_with_identical_payload_cannot_touch_admit(self):
        self.elect_business()
        self.fc_run('handoff-dw', {'op': 'handoff', 'id': 'handoff-dw', 'domain': DOMAIN,
                                'resource': RESOURCE, 'strategy': 'drain-wait',
                                'holder': 'business-controller', 'at': 22})
        # The tuple the old mode language cannot represent.
        self.assertEqual(self.fc_run('biz-tt', {'op': 'write', 'id': 'biz-tt', 'domain': DOMAIN,
                                             'resource': RESOURCE,
                                             'holder': 'business-controller', 'admit': True,
                                             'at': 23})['tuple'], [True, True])
        # The old SDK sends mode=drain: byte-identical payload to a genuine
        # modify-intent write, but its admit component is filtered.
        qid = 'q-drain'
        self.fc_run(qid, {'op': 'enqueue', 'id': qid, 'executor': LEGACY, 'domain': DOMAIN,
                       'resource': RESOURCE, 'step': STEP, 'term': TERM1, 'token': TOKEN,
                       'mode': 'drain'})
        out = self.fc_run('apply-drain', {'op': 'apply', 'id': 'apply-drain',
                                       'executor': LEGACY, 'at': 24})
        self.assertEqual(out['decision'], 'applied')
        self.assertEqual(self.snapshot()['tuple'], [True, True])
        read = self.fc_run('legacy-read', {'op': 'read', 'id': 'legacy-read', 'executor': LEGACY})
        self.assertEqual(read['mode'], 'drain')
        self.assertTrue(read['stale'])  # projected mode disagrees with real tuple

    def test_isolate_handoff_is_verifiable_with_queued_write_and_restart(self):
        # The sidecar has an accepted-but-unexecuted holistic write and may restart.
        self.assertEqual(self.enqueue_serve('q-iso')['decision'], 'legacy_queued')
        self.fc_run('reg-iso', {'op': 'executor', 'id': ISOLATED, 'kind': 'isolated-sidecar'})
        self.elect_business()
        handoff = self.fc_run('iso', {'op': 'handoff', 'id': 'iso', 'domain': DOMAIN,
                                   'resource': RESOURCE, 'strategy': 'isolate',
                                   'executor': ISOLATED, 'holder': 'business-controller', 'at': 22})
        self.assertEqual(handoff['decision'], 'admit_delivered_isolated')
        new_inc = handoff['incarnation']
        self.assertEqual(self.snapshot()['incarnation'], new_inc)
        # Business finally writes (True, True) on the new object identity.
        self.assertEqual(self.fc_run('biz-tt-iso', {'op': 'write', 'id': 'biz-tt-iso',
                                                 'domain': DOMAIN, 'resource': RESOURCE,
                                                 'holder': 'business-controller',
                                                 'admit': True, 'drain': True, 'at': 23})['tuple'],
                         [True, True])
        # Old sidecar restarts; its persistent queue survives, projection is lost.
        self.fc_run('restart', {'op': 'restart', 'id': 'restart', 'executor': LEGACY})
        late = self.fc_run('apply-late', {'op': 'apply', 'id': 'apply-late',
                                       'executor': LEGACY, 'at': 27})
        self.assertEqual(late['decision'], 'applied')
        self.assertNotEqual(late['incarnation'], new_inc)  # landed on retired identity
        # The client-visible state on the active identity is untouched.
        self.assertEqual(self.snapshot()['tuple'], [True, True])
        # A further queued holistic write is likewise confined to the old identity.
        self.enqueue_serve('q-iso-2')
        self.fc_run('apply-late-2', {'op': 'apply', 'id': 'apply-late-2', 'executor': LEGACY, 'at': 28})
        self.assertEqual(self.snapshot()['tuple'], [True, True])
        # The old sidecar can no longer even serve a read for the active identity.
        self.assertEqual(self.fc_run('read-old', {'op': 'read', 'id': 'read-old',
                                               'executor': LEGACY})['decision'], 'unknown_executor')

    def test_reconnected_old_instance_never_auto_controls_new_identity(self):
        # An effect produced under the prior authorization is recorded against the
        # original object identity before the handoff.
        self.assertEqual(self.enqueue_serve('q-before-iso')['decision'], 'legacy_queued')
        self.fc_run('apply-before-iso', {'op': 'apply', 'id': 'apply-before-iso',
                                         'executor': LEGACY, 'at': 12})
        self.fc_run('reg-iso2', {'op': 'executor', 'id': ISOLATED, 'kind': 'isolated-sidecar'})
        self.elect_business()
        handoff = self.fc_run('iso2', {'op': 'handoff', 'id': 'iso2', 'domain': DOMAIN,
                                    'resource': RESOURCE, 'strategy': 'isolate',
                                    'executor': ISOLATED, 'holder': 'business-controller', 'at': 22})
        # An old-style instance comes back online and re-registers.
        self.fc_run('reg-leg-2', {'op': 'executor', 'id': 'sidecar-legacy-reborn',
                               'kind': 'legacy-sidecar'})
        snap = self.snapshot()
        self.assertEqual(snap['controllers']['admit'], 'business-controller')
        self.assertEqual(snap['controllers']['drain'], 'legacy-controller')
        # It cannot enqueue against an incarnation it does not host.
        rejected = fc.run(self.db, {'op': 'enqueue', 'event_id': 'q-reborn', 'id': 'q-reborn',
                                    'executor': 'sidecar-legacy-reborn', 'domain': DOMAIN,
                                    'resource': RESOURCE, 'step': STEP, 'term': TERM1,
                                    'token': TOKEN, 'mode': 'serve'})
        self.assertEqual(rejected['decision'], 'executor_not_hosting_entity')
        # Records produced under the prior authorization remain interpretable
        # under that older object identity.
        retired = store.one(self.db, 'SELECT * FROM fc_incarnations WHERE id<>? ORDER BY seq',
                            (handoff['incarnation'],))
        self.assertEqual(retired['state'], 'retired')
        self.assertTrue(store.one(self.db, 'SELECT 1 FROM fc_writes WHERE incarnation=?',
                                  (retired['id'],)))

    def _two_site_snapshot(self, applied_on_site_a):
        """Replay the identical event log on a fresh database: a shared snapshot."""
        site_dir = tempfile.TemporaryDirectory()
        self.addCleanup(site_dir.cleanup)
        db = store.connect(Path(site_dir.name) / 'site.sqlite')
        self.addCleanup(db.close)
        for fixture, module in (('lease_normal', lease), ('plan_normal', plan)):
            for event in json.loads((ROOT / 'fixtures' / (fixture + '.json')).read_text(encoding='utf8')):
                module.run(db, event)
        for eid, cmd in [
                ('reg', {'op': 'executor', 'id': LEGACY, 'kind': 'legacy-sidecar'}),
                ('ent', {'op': 'entity', 'id': 'ent', 'executor': LEGACY,
                         'domain': DOMAIN, 'resource': RESOURCE, 'at': 6}),
                ('q', {'op': 'enqueue', 'id': 'q', 'executor': LEGACY, 'domain': DOMAIN,
                       'resource': RESOURCE, 'step': STEP, 'term': TERM1,
                       'token': TOKEN, 'mode': 'serve'})]:
            fc.run(db, dict(cmd, event_id=eid))
        if applied_on_site_a:
            fc.run(db, {'op': 'apply', 'event_id': 'ap', 'id': 'ap',
                        'executor': LEGACY, 'at': 9})
        return db

    def test_two_site_drill_from_same_snapshot(self):
        # Site A: the holistic (True, False) write was applied but its receipt was lost.
        site_a = self._two_site_snapshot(applied_on_site_a=True)
        # Site B: the identical write was only accepted and has not executed.
        site_b = self._two_site_snapshot(applied_on_site_a=False)

        def probe(db, eid):
            return fc.run(db, {'op': 'probe', 'event_id': eid, 'id': eid, 'executor': LEGACY})

        # Late local read round-trips: the sidecar may answer with a stale mode.
        # Site A still projects 'serve'; site B lost its projection on restart.
        fc.run(site_b, {'op': 'restart', 'event_id': 'rb', 'id': 'rb', 'executor': LEGACY})
        read_a = fc.run(site_a, {'op': 'read', 'event_id': 'rd-a', 'id': 'rd-a',
                                 'executor': LEGACY})
        self.assertEqual(read_a['mode'], 'serve')
        read_b = fc.run(site_b, {'op': 'read', 'event_id': 'rd-b', 'id': 'rd-b',
                                 'executor': LEGACY})
        self.assertIsNone(read_b['mode'])
        self.assertTrue(read_b['stale'])
        # Neither projection is a safety input.
        self.assertEqual(probe(site_a, 'pb-a')['queued'], 0)
        self.assertEqual(probe(site_b, 'pb-b')['queued'], 1)

        for db in (site_a, site_b):
            lease.run(db, {'op': 'elect', 'event_id': 'e2', 'domain': DOMAIN, 'term': 2,
                           'holder': 'business-controller', 'at': 21, 'until': 40})

        verdict_a = fc.run(site_a, {'op': 'recover', 'event_id': 'rc-a', 'domain': DOMAIN,
                                    'resource': RESOURCE, 'at': 22})
        verdict_b = fc.run(site_b, {'op': 'recover', 'event_id': 'rc-b', 'domain': DOMAIN,
                                    'resource': RESOURCE, 'at': 22})
        self.assertTrue(verdict_a['boundary_proven'])
        self.assertFalse(verdict_b['boundary_proven'])
        self.assertEqual(verdict_b['queued_legacy_writes'], 1)

        # Site A proves the boundary via the cursor and delivers in place.
        self.assertEqual(fc.run(site_a, {'op': 'handoff', 'event_id': 'h-a', 'id': 'h-a',
                                         'domain': DOMAIN, 'resource': RESOURCE,
                                         'strategy': 'drain-wait',
                                         'holder': 'business-controller',
                                         'at': 23})['decision'], 'admit_delivered_boundary')
        write_a = fc.run(site_a, {'op': 'write', 'event_id': 'w-a', 'id': 'w-a',
                                  'domain': DOMAIN, 'resource': RESOURCE,
                                  'holder': 'business-controller', 'admit': True,
                                  'drain': True, 'at': 24})
        self.assertEqual(write_a['tuple'], [True, True])
        # A late field-agnostic receipt cannot regress the delivered field.
        self.assertEqual(takeover.run(site_a, {'op': 'receipt', 'event_id': 'late-a',
                                               'id': 'late-a', 'step': STEP, 'term': TERM1,
                                               'token': TOKEN, 'effect': 'applied'})['decision'],
                         'effect_confirmed')
        self.assertEqual(fc.run(site_a, {'op': 'snapshot', 'event_id': 'snap-a',
                                         'domain': DOMAIN, 'resource': RESOURCE})['tuple'],
                         [True, True])

        # Site B cannot promise in-place control while the queued write may land.
        self.assertEqual(fc.run(site_b, {'op': 'handoff', 'event_id': 'h-b-wait',
                                         'id': 'h-b-wait', 'domain': DOMAIN,
                                         'resource': RESOURCE, 'strategy': 'drain-wait',
                                         'holder': 'business-controller',
                                         'at': 23})['decision'], 'boundary_unproven')
        self.assertEqual(fc.run(site_b, {'op': 'write', 'event_id': 'w-b-denied',
                                         'id': 'w-b-denied', 'domain': DOMAIN,
                                         'resource': RESOURCE,
                                         'holder': 'business-controller',
                                         'admit': True, 'at': 24})['decision'],
                         'field_control_denied')
        # It moves to an isolated sidecar instead.
        fc.run(site_b, {'op': 'executor', 'event_id': 'reg-iso-b', 'id': ISOLATED,
                        'kind': 'isolated-sidecar'})
        hb = fc.run(site_b, {'op': 'handoff', 'event_id': 'h-b-iso', 'id': 'h-b-iso',
                             'domain': DOMAIN, 'resource': RESOURCE, 'strategy': 'isolate',
                             'executor': ISOLATED, 'holder': 'business-controller', 'at': 25})
        self.assertEqual(hb['decision'], 'admit_delivered_isolated')
        write_b = fc.run(site_b, {'op': 'write', 'event_id': 'w-b', 'id': 'w-b',
                                  'domain': DOMAIN, 'resource': RESOURCE,
                                  'holder': 'business-controller', 'admit': True,
                                  'drain': True, 'at': 26})
        self.assertEqual(write_b['tuple'], [True, True])
        # The queued legacy write finally applies (and another generic receipt
        # follows), but the client-visible new state cannot be overwritten.
        fc.run(site_b, {'op': 'apply', 'event_id': 'ap-b', 'id': 'ap-b',
                        'executor': LEGACY, 'at': 29})
        takeover.run(site_b, {'op': 'receipt', 'event_id': 'rcpt-b', 'id': 'rcpt-b',
                              'step': STEP, 'term': TERM1, 'token': TOKEN, 'effect': 'applied'})
        self.assertEqual(fc.run(site_b, {'op': 'snapshot', 'event_id': 'snap-b',
                                         'domain': DOMAIN,
                                         'resource': RESOURCE})['tuple'], [True, True])

    def test_fixture_example_and_replay(self):
        # The fixture is self-contained, so run it on a fresh database.
        fresh_dir = tempfile.TemporaryDirectory()
        self.addCleanup(fresh_dir.cleanup)
        fresh_path = Path(fresh_dir.name) / 'fixture.sqlite'
        fdb = store.connect(fresh_path)
        self.addCleanup(fdb.close)
        for fixture, module in (('lease_normal', lease), ('plan_normal', plan)):
            for event in json.loads((ROOT / 'fixtures' / (fixture + '.json')).read_text(encoding='utf8')):
                module.run(fdb, event)
        records = []
        for event in json.loads((ROOT / 'fixtures' / 'field_control_examples.json').read_text(encoding='utf8')):
            module = {'lease': lease, 'plan': plan, 'takeover': takeover}.get(
                event.get('subsystem'), fc)
            records.append(module.run(fdb, event))
        self.assertEqual(records[0]['decision'], 'executor_registered')
        self.assertEqual(records[1]['decision'], 'entity_registered')
        self.assertEqual(records[1]['tuple'], [False, True])
        self.assertEqual(records[-1]['tuple'], [True, True])
        self.assertTrue(store.replay(fresh_path)['verified'])


if __name__ == '__main__':
    unittest.main()

import base64
import json
import tempfile
import unittest
from pathlib import Path

from leadercourt import lease, mirror, store


CONTENT = {
    'old-a': 'AAA',
    'new-a': 'aaa',
    'old-b': 'BBB',
    'new-b': 'aab',
}
DIGEST = {name: mirror.digest_bytes(value.encode()) for name, value in CONTENT.items()}
PATCH = bytes([2, 3])
PATCH_B64 = base64.b64encode(PATCH).decode()


def b64(name):
    return base64.b64encode(CONTENT[name].encode()).decode()


class MirrorMigrationTestBase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'mirror.sqlite'
        self.db = store.connect(self.path)
        self.addCleanup(self.db.close)
        self.seq = 0
        lease.run(self.db, {
            'op': 'domain', 'event_id': 'domain-1', 'id': 'domain-a',
            'generation': 1, 'members': ['svc-a', 'svc-b'],
        })

    def call(self, op, **command):
        self.seq += 1
        command.setdefault('event_id', f'event-{self.seq}')
        command['op'] = op
        return mirror.run(self.db, command)

    def restart(self):
        self.db.close()
        self.db = store.connect(self.path)

    def replay_verified(self):
        result = store.replay(self.path)
        self.assertTrue(result['verified'], result)
        return result

    def setup_world(self, node='node', capacity=13):
        result = self.call('node', id=node, domain='domain-a', capacity=capacity)
        self.assertEqual(result['decision'], 'node_registered')
        for resource, old_alias, new_alias in [
                ('svc-a', 'old-a', 'new-a'), ('svc-b', 'old-b', 'new-b')]:
            for revision, alias in [('old', old_alias), ('new', new_alias)]:
                manifest = self.call(
                    'manifest_put', node=node, resource=resource, revision=revision,
                    digest=DIGEST[alias], bytes=3,
                    layers=[{'digest': DIGEST[alias], 'bytes': 3}])
                self.assertEqual(manifest['decision'], 'manifest_recorded', manifest)
        for alias, resource in [('old-a', 'svc-a'), ('old-b', 'svc-b')]:
            seeded = self.call(
                'seed_layer', node=node, digest=DIGEST[alias], bytes=3,
                content_b64=b64(alias))
            self.assertEqual(seeded['decision'], 'layer_seeded', seeded)
            opened = self.call(
                'reader_open', node=node, reader=f'reader-{resource}',
                resource=resource, digest=DIGEST[alias])
            self.assertEqual(opened['decision'], 'reader_opened')
        sources = [
            dict(source_id='a-full', resource='svc-a', source='new-a', kind='full'),
            dict(source_id='b-full', resource='svc-b', source='new-b', kind='full'),
            dict(source_id='b-delta', resource='svc-b', source='new-b', kind='delta'),
        ]
        for spec in sources:
            command = {
                'node': node,
                'source_id': spec['source_id'],
                'resource': spec['resource'],
                'target_digest': DIGEST[spec['source']],
                'target_bytes': 3,
                'kind': spec['kind'],
                'approved': True,
                'chunk_size': 1,
            }
            if spec['kind'] == 'full':
                command['payload_b64'] = b64(spec['source'])
            else:
                command.update(
                    payload_b64=PATCH_B64,
                    base_digest=DIGEST['new-a'],
                    temp_bytes=2,
                    network_bytes=2,
                )
            registered = self.call('source_register', **command)
            self.assertEqual(registered['decision'], 'source_registered', registered)

    def authorize(self, mode, auth_id=None, node='node'):
        auth_id = auth_id or f'auth-{mode}'
        result = self.call(
            'authorize_switch', node=node, auth_id=auth_id, mode=mode,
            resources=['svc-a', 'svc-b'],
            targets={'svc-a': DIGEST['new-a'], 'svc-b': DIGEST['new-b']},
            version_group='vg-1' if mode == 'group' else None)
        self.assertEqual(result['decision'], 'switch_authorized', result)
        return auth_id

    def prepare_a(self, node='node', declaration='decl-svc-a'):
        pulled = self.call(
            'pull_declaration', node=node, declaration_id=declaration,
            source_id='a-full')
        self.assertEqual(pulled['decision'], 'target_streamed_unverified', pulled)
        verified = self.call('verify_declaration', node=node, declaration_id=declaration)
        self.assertEqual(verified['decision'], 'layer_verified', verified)

    def prepare_b_full(self, node='node', declaration='decl-svc-b'):
        pulled = self.call(
            'pull_declaration', node=node, declaration_id=declaration,
            source_id='b-full')
        self.assertEqual(pulled['decision'], 'target_streamed_unverified', pulled)
        verified = self.call('verify_declaration', node=node, declaration_id=declaration)
        self.assertEqual(verified['decision'], 'layer_verified', verified)

    def assert_usage(self, node, used=None, peak=None, network=None):
        snap = self.call('usage_snapshot', node=node)
        if used is not None:
            self.assertEqual(snap['used_bytes'], used, snap)
        if peak is not None:
            self.assertEqual(snap['peak_bytes'], peak, snap)
        if network is not None:
            self.assertEqual(snap['network_bytes'], network, snap)
        return snap


class IndependentMigrationTests(MirrorMigrationTestBase):
    def test_a_switches_first_and_resumable_delta_completes_b(self):
        self.setup_world()
        auth_id = self.authorize('independent')
        plan = self.call('plan_migration', node='node', plan_id='plan-ind', auth_id=auth_id)
        self.assertEqual(plan['decision'], 'migration_plan', plan)
        self.assertEqual(plan['peak_bytes'], 11)
        self.assertEqual(plan['network_bytes'], 5)
        self.assertEqual(plan['source_choices']['svc-a'], 'a-full')
        self.assertEqual(plan['source_choices']['svc-b'], 'b-delta')
        self.assertEqual([step['op'] for step in plan['steps'][:5]],
                         ['pull_declaration', 'verify_declaration', 'publish_switch',
                          'handoff_reader', 'evict'])

        self.prepare_a()
        self.assert_usage('node', used=9, peak=9, network=3)
        self.assertEqual(mirror.visible_versions(self.db, 'node'),
                         {'svc-a': DIGEST['old-a'], 'svc-b': DIGEST['old-b']})

        switched_a = self.call(
            'publish_switch', node='node', auth_id=auth_id, resource='svc-a')
        self.assertEqual(switched_a['decision'], 'resource_switched', switched_a)
        self.assertEqual(switched_a['after']['svc-a'], DIGEST['new-a'])
        self.assertEqual(switched_a['after']['svc-b'], DIGEST['old-b'])
        self.assertEqual(mirror.visible_versions(self.db, 'node'),
                         {'svc-a': DIGEST['new-a'], 'svc-b': DIGEST['old-b']})

        handoff_a = self.call('handoff_reader', node='node', reader='reader-svc-a')
        self.assertEqual(handoff_a['decision'], 'reader_handed_off')
        evict_old_a = self.call('evict', node='node', digest=DIGEST['old-a'])
        self.assertEqual(evict_old_a['decision'], 'evicted')
        self.assert_usage('node', used=6, peak=9, network=3)

        first = self.call(
            'pull_declaration', node='node', declaration_id='decl-b',
            source_id='b-delta', max_new_shards=1)
        self.assertEqual(first['decision'], 'pull_interrupted', first)
        self.assertEqual(first['transferred_bytes'], 1)
        self.assertEqual(first['reused_bytes'], 0)
        self.assertEqual(first['completed_shards'], 1)
        self.assertEqual(first['total_shards'], 2)
        self.assert_usage('node', used=7, peak=9, network=4)

        recovered = self.call('recover_migration', node='node')
        decl_report = next(item for item in recovered['declarations']
                           if item['declaration_id'] == 'decl-b')
        self.assertFalse(decl_report['readable'])
        self.assertEqual(decl_report['reusable_receipted_bytes'], 1)

        # A real process restart closes and reopens the durable database.
        self.restart()
        recovered_after_restart = mirror.run(self.db, {
            'op': 'recover_migration', 'event_id': 'recover-after-restart', 'node': 'node'})
        decl_report = next(item for item in recovered_after_restart['declarations']
                           if item['declaration_id'] == 'decl-b')
        self.assertEqual(decl_report['state'], 'pull_interrupted')
        self.assertFalse(decl_report['readable'])
        self.assertEqual(decl_report['reusable_receipted_bytes'], 1)
        self.assertNotIn(DIGEST['new-b'], mirror.readable_digests(self.db, 'node'))
        self.assert_usage('node', used=7, peak=9, network=4)

        resume = mirror.run(self.db, {
            'op': 'pull_declaration', 'event_id': 'b-resume', 'node': 'node',
            'declaration_id': 'decl-b', 'source_id': 'b-delta', 'resume': True})
        self.assertEqual(resume['decision'], 'delta_staged_unverified', resume)
        self.assertEqual(resume['transferred_bytes'], 1)
        self.assertEqual(resume['reused_bytes'], 1)
        self.assertEqual(resume['network_bytes_this_call'], 1)
        self.assert_usage('node', used=8, peak=9, network=5)

        restored = self.call('restore_declaration', node='node', declaration_id='decl-b')
        self.assertEqual(restored['decision'], 'target_restored_unverified', restored)
        self.assert_usage('node', used=11, peak=11, network=5)
        self.assertNotIn(DIGEST['new-b'], mirror.readable_digests(self.db, 'node'))

        verified_b = self.call('verify_declaration', node='node', declaration_id='decl-b')
        self.assertEqual(verified_b['decision'], 'layer_verified')
        self.assert_usage('node', used=9, peak=11, network=5)

        switched_b = self.call(
            'publish_switch', node='node', auth_id=auth_id, resource='svc-b')
        self.assertEqual(switched_b['decision'], 'resource_switched')
        self.assertEqual(mirror.visible_versions(self.db, 'node'),
                         {'svc-a': DIGEST['new-a'], 'svc-b': DIGEST['new-b']})
        self.call('handoff_reader', node='node', reader='reader-svc-b')
        self.assertEqual(self.call('evict', node='node', digest=DIGEST['old-b'])['decision'],
                         'evicted')
        self.assert_usage('node', used=6, peak=11, network=5)
        replay = self.replay_verified()
        self.assertGreater(replay['events'], 0)

    def test_selected_plan_steps_are_directly_executable(self):
        self.setup_world()
        auth_id = self.authorize('independent')
        plan = self.call('plan_migration', node='node', plan_id='exec-ind', auth_id=auth_id)
        for step in plan['steps']:
            result = mirror.run(self.db, dict(step))
            self.assertNotIn(result['decision'], {
                'cache_full', 'base_layer_unavailable', 'unknown_operation',
                'group_switch_barrier', 'target_not_readable'}, result)
        self.assertEqual(mirror.visible_versions(self.db, 'node'),
                         {'svc-a': DIGEST['new-a'], 'svc-b': DIGEST['new-b']})
        self.assert_usage('node', used=6, peak=11, network=5)
        self.replay_verified()


class MissingProgressReceiptTests(MirrorMigrationTestBase):
    def test_missing_receipt_forces_refetch_even_if_shard_survives(self):
        self.setup_world()
        self.authorize('independent')
        self.prepare_a()
        self.call('publish_switch', node='node', auth_id='auth-independent', resource='svc-a')
        self.call('handoff_reader', node='node', reader='reader-svc-a')
        self.call('evict', node='node', digest=DIGEST['old-a'])
        first = self.call(
            'pull_declaration', node='node', declaration_id='decl-b',
            source_id='b-delta', max_new_shards=1)
        self.assertEqual(first['decision'], 'pull_interrupted')

        fault = self.call(
            'offline_fault', node='node', fault='lose_receipt',
            declaration_id='decl-b', role='delta', ordinal=0)
        self.assertEqual(fault['decision'], 'offline_fault_applied')
        self.call('recover_migration', node='node')
        resume = self.call(
            'pull_declaration', node='node', declaration_id='decl-b',
            source_id='b-delta')
        self.assertEqual(resume['reused_bytes'], 0)
        self.assertEqual(resume['transferred_bytes'], 2)
        restored = self.call('restore_declaration', node='node', declaration_id='decl-b')
        self.assertEqual(restored['decision'], 'target_restored_unverified')
        self.assertEqual(self.call('verify_declaration', node='node',
                                   declaration_id='decl-b')['decision'], 'layer_verified')
        self.replay_verified()

    def test_missing_shard_forces_refetch_even_if_receipt_survives(self):
        self.setup_world()
        self.authorize('independent')
        self.prepare_a()
        self.call('publish_switch', node='node', auth_id='auth-independent', resource='svc-a')
        self.call('handoff_reader', node='node', reader='reader-svc-a')
        self.call('evict', node='node', digest=DIGEST['old-a'])
        self.call('pull_declaration', node='node', declaration_id='decl-b',
                  source_id='b-delta', max_new_shards=1)
        self.assertEqual(self.call(
            'offline_fault', node='node', fault='lose_shard',
            declaration_id='decl-b', role='delta', ordinal=0)['decision'],
            'offline_fault_applied')
        recovered = self.call('recover_migration', node='node')
        report = next(x for x in recovered['declarations'] if x['declaration_id'] == 'decl-b')
        self.assertEqual(report['reusable_receipted_bytes'], 0)
        resume = self.call('pull_declaration', node='node', declaration_id='decl-b',
                           source_id='b-delta')
        self.assertEqual(resume['reused_bytes'], 0)
        self.assertEqual(resume['transferred_bytes'], 2)
        self.assertEqual(self.call('restore_declaration', node='node',
                                   declaration_id='decl-b')['decision'],
                         'target_restored_unverified')
        self.assertEqual(self.call('verify_declaration', node='node',
                                   declaration_id='decl-b')['decision'], 'layer_verified')
        self.replay_verified()


class GroupSwitchTests(MirrorMigrationTestBase):
    def test_group_cannot_switch_a_early_and_uses_full_b_peak_12(self):
        self.setup_world()
        auth_id = self.authorize('group')
        plan = self.call('plan_migration', node='node', plan_id='plan-group', auth_id=auth_id)
        self.assertEqual(plan['decision'], 'migration_plan', plan)
        self.assertEqual(plan['source_choices']['svc-a'], 'a-full')
        self.assertEqual(plan['source_choices']['svc-b'], 'b-full')
        self.assertEqual(plan['peak_bytes'], 12)
        self.assertEqual(plan['network_bytes'], 6)
        self.assertTrue(any(
            item['reason'] == 'target_restore_would_exceed_capacity'
            and item['required_peak_bytes'] == 14
            for item in plan['rejected']), plan['rejected'])

        observations = [mirror.visible_versions(self.db, 'node')]
        self.prepare_a()
        observations.append(mirror.visible_versions(self.db, 'node'))

        early = self.call('publish_switch', node='node', auth_id=auth_id, resource='svc-a')
        self.assertEqual(early['decision'], 'group_switch_barrier', early)
        self.assertEqual(mirror.visible_versions(self.db, 'node'), observations[0])

        not_ready = self.call('publish_switch', node='node', auth_id=auth_id)
        self.assertEqual(not_ready['decision'], 'group_not_ready', not_ready)

        denied = self.call('evict', node='node', digest=DIGEST['old-a'])
        self.assertEqual(denied['decision'], 'eviction_denied')
        self.assertEqual(denied.get('reason'), 'pinned')

        pulled_b = self.call('pull_declaration', node='node', declaration_id='decl-b',
                             source_id='b-full')
        self.assertEqual(pulled_b['decision'], 'target_streamed_unverified')
        self.assert_usage('node', used=12, peak=12, network=6)
        self.call('verify_declaration', node='node', declaration_id='decl-b')
        self.assert_usage('node', used=12, peak=12, network=6)
        observations.append(mirror.visible_versions(self.db, 'node'))

        switched = self.call('publish_switch', node='node', auth_id=auth_id)
        self.assertEqual(switched['decision'], 'group_switched', switched)
        self.assertEqual(switched['before'], {
            'svc-a': DIGEST['old-a'], 'svc-b': DIGEST['old-b']})
        self.assertEqual(switched['after'], {
            'svc-a': DIGEST['new-a'], 'svc-b': DIGEST['new-b']})
        observations.append(mirror.visible_versions(self.db, 'node'))

        # Readers only ever observe all-old or all-new.
        self.assertEqual(observations[0], observations[1])
        self.assertEqual(observations[0], {
            'svc-a': DIGEST['old-a'], 'svc-b': DIGEST['old-b']})
        self.assertEqual(observations[2], observations[0])
        self.assertEqual(observations[3], {
            'svc-a': DIGEST['new-a'], 'svc-b': DIGEST['new-b']})

        for reader in ('reader-svc-a', 'reader-svc-b'):
            self.assertEqual(self.call('handoff_reader', node='node', reader=reader)['decision'],
                             'reader_handed_off')
        self.assertEqual(self.call('evict', node='node', digest=DIGEST['old-a'])['decision'],
                         'evicted')
        self.assertEqual(self.call('evict', node='node', digest=DIGEST['old-b'])['decision'],
                         'evicted')
        self.assert_usage('node', used=6, peak=12, network=6)
        self.replay_verified()

    def test_selected_group_plan_steps_are_directly_executable(self):
        self.setup_world()
        auth_id = self.authorize('group')
        plan = self.call('plan_migration', node='node', plan_id='exec-grp', auth_id=auth_id)
        for step in plan['steps']:
            result = mirror.run(self.db, dict(step))
            self.assertNotIn(result['decision'], {
                'cache_full', 'base_layer_unavailable', 'unknown_operation',
                'group_switch_barrier', 'group_not_ready'}, result)
        visible = mirror.visible_versions(self.db, 'node')
        self.assertEqual(visible, {
            'svc-a': DIGEST['new-a'], 'svc-b': DIGEST['new-b']})
        self.assert_usage('node', used=6, peak=12, network=6)
        self.replay_verified()

    def test_group_has_no_path_at_capacity_11(self):
        self.setup_world(node='tight-group', capacity=11)
        auth_id = self.authorize('group', node='tight-group')
        plan = self.call('plan_migration', node='tight-group', plan_id='p', auth_id=auth_id)
        self.assertEqual(plan['decision'], 'migration_impossible')
        self.assertFalse(plan['feasible'])
        self.assertTrue(any(x.get('required_peak_bytes') == 12 for x in plan['rejected']))
        self.assertTrue(any(x.get('required_peak_bytes') == 14 for x in plan['rejected']))


class QuotaAndRestartTests(MirrorMigrationTestBase):
    def test_quota_is_checked_before_any_network_byte(self):
        self.setup_world(node='tight', capacity=6)
        before = self.assert_usage('tight', used=6, peak=6, network=0)
        result = self.call('pull_declaration', node='tight', declaration_id='decl-a',
                           source_id='a-full')
        self.assertEqual(result['decision'], 'cache_full', result)
        self.assertEqual(result['would_write_bytes'], 1)
        self.assertEqual(result['network_bytes_this_call'], 0)
        after = self.assert_usage('tight', used=6, peak=6, network=0)
        self.assertEqual(before['network_bytes'], after['network_bytes'])

        self.restart()
        recovered = mirror.run(self.db, {
            'op': 'recover_migration', 'event_id': 'recover-tight', 'node': 'tight'})
        decl = next(x for x in recovered['declarations'] if x['declaration_id'] == 'decl-a')
        self.assertTrue(decl['started_record_present'])
        self.assertFalse(decl['readable'])
        self.assertEqual(decl['reusable_receipted_bytes'], 0)
        self.replay_verified()

    def test_planner_is_independent_of_source_row_order(self):
        self.setup_world()
        rows = store.many(self.db, 'SELECT * FROM mirror_sources WHERE mirror=?', ('node',))
        common = dict(
            capacity=13,
            layer_sizes={DIGEST['old-a']: 3, DIGEST['old-b']: 3},
            old_digests={'svc-a': DIGEST['old-a'], 'svc-b': DIGEST['old-b']},
            target_digests={'svc-a': DIGEST['new-a'], 'svc-b': DIGEST['new-b']},
            target_sizes={DIGEST['new-a']: 3, DIGEST['new-b']: 3},
            pin_pairs=[('svc-a', DIGEST['old-a']), ('svc-b', DIGEST['old-b'])],
            eligible={'svc-a', 'svc-b'},
        )
        forward = mirror.search_migration(sources=rows, mode='independent', **common)
        reversed_rows = list(reversed(rows))
        backward = mirror.search_migration(sources=reversed_rows, mode='independent', **common)
        self.assertTrue(forward['feasible'])
        self.assertEqual(forward['plans'][0]['source_choices'],
                         backward['plans'][0]['source_choices'])
        self.assertEqual((forward['plans'][0]['peak_bytes'], forward['plans'][0]['network_bytes']),
                         (11, 5))
        # A deliberately shuffled order must still select the cheaper delta.
        shuffled = [rows[2], rows[0], rows[1]]
        mixed = mirror.search_migration(sources=shuffled, mode='independent', **common)
        self.assertEqual(mixed['plans'][0]['source_choices']['svc-b'], 'b-delta')


class JsonFixtureTests(MirrorMigrationTestBase):
    def test_offline_json_fixture_executes_and_replays(self):
        path = Path(__file__).resolve().parents[1] / 'fixtures' / 'mirror_migration_examples.json'
        commands = json.loads(path.read_text(encoding='utf-8'))
        results = {command['event_id']: mirror.run(self.db, command) for command in commands}

        self.assertEqual(results['ind-plan']['decision'], 'migration_plan')
        self.assertEqual(results['ind-plan']['peak_bytes'], 11)
        self.assertEqual(results['ind-delta-first-shard']['decision'], 'pull_interrupted')
        self.assertEqual(results['ind-delta-resume']['reused_bytes'], 1)
        self.assertEqual(results['ind-publish-a']['decision'], 'resource_switched')
        self.assertEqual(results['ind-usage']['peak_bytes'], 11)
        self.assertEqual(results['ind-usage']['network_bytes'], 5)

        self.assertEqual(results['grp-early-a-denied']['decision'], 'group_switch_barrier')
        self.assertEqual(results['grp-not-ready-denied']['decision'], 'group_not_ready')
        self.assertEqual(results['grp-evict-a-denied']['decision'], 'eviction_denied')
        self.assertEqual(results['grp-publish']['decision'], 'group_switched')
        self.assertEqual(results['grp-usage']['peak_bytes'], 12)
        self.assertEqual(results['grp-usage']['network_bytes'], 6)

        self.assertEqual(results['tight-pull-blocked']['decision'], 'cache_full')
        self.assertEqual(results['tight-pull-blocked']['network_bytes'], 0)
        self.assertFalse(next(x for x in results['tight-recover']['declarations']
                              if x['declaration_id'] == 'tight-decl-a')['readable'])
        replay = self.replay_verified()
        self.assertEqual(replay['events'], len(commands) + 1)  # includes domain-1


class LeaseMembershipTests(MirrorMigrationTestBase):
    def test_removed_resource_loses_publication_but_keeps_pin_until_release(self):
        self.setup_world()
        auth_id = self.authorize('independent')
        self.prepare_a()
        lease.run(self.db, {
            'op': 'domain', 'event_id': 'domain-2', 'id': 'domain-a',
            'generation': 2, 'members': ['svc-b']})

        blocked = self.call('publish_switch', node='node', auth_id=auth_id, resource='svc-a')
        self.assertEqual(blocked['decision'], 'new_version_ineligible', blocked)
        self.assertEqual(mirror.visible_versions(self.db, 'node')['svc-a'], DIGEST['old-a'])

        denied = self.call('evict', node='node', digest=DIGEST['old-a'])
        self.assertEqual(denied['decision'], 'eviction_denied')
        self.assertEqual(denied['reason'], 'pinned')
        late_reader = self.call(
            'reader_open', node='node', reader='reader-late',
            resource='svc-a', digest=DIGEST['old-a'])
        self.assertEqual(late_reader['decision'], 'pin_denied')

        # Explicit release after the member change must be allowed.
        unpinned = self.call('unpin', node='node', resource='svc-a', digest=DIGEST['old-a'])
        self.assertEqual(unpinned['decision'], 'unpinned')
        evicted = self.call('evict', node='node', digest=DIGEST['old-a'])
        self.assertEqual(evicted['decision'], 'evicted')
        self.replay_verified()

    def test_group_publication_is_not_partial_after_member_removal(self):
        self.setup_world()
        auth_id = self.authorize('group')
        self.prepare_a()
        self.prepare_b_full()
        before = mirror.visible_versions(self.db, 'node')
        lease.run(self.db, {
            'op': 'domain', 'event_id': 'domain-2', 'id': 'domain-a',
            'generation': 2, 'members': ['svc-b']})
        blocked = self.call('publish_switch', node='node', auth_id=auth_id)
        self.assertEqual(blocked['decision'], 'new_version_ineligible')
        self.assertEqual(blocked['revoked_resources'], ['svc-a'])
        self.assertEqual(mirror.visible_versions(self.db, 'node'), before)
        self.assertEqual(self.call('evict', node='node', digest=DIGEST['old-a'])['decision'],
                         'eviction_denied')
        self.replay_verified()


if __name__ == '__main__':
    unittest.main()

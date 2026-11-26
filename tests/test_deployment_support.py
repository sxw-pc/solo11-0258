import json
import tempfile
import unittest
from pathlib import Path

from leadercourt import experiment, lease, plan, recovery, store


class DeploymentSupportTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / 'test.sqlite'
        self.db = store.connect(self.path)
        self.addCleanup(self.db.close)
        self.apply('lease_normal', lease)
        self.apply('plan_normal', plan)

    def apply(self, fixture, default):
        source = Path(__file__).resolve().parents[1] / 'fixtures' / (fixture + '.json')
        return [(plan if event.get('subsystem') == 'plan' else default).run(self.db,event)
                for event in json.loads(source.read_text(encoding='utf-8'))]

    def test_experiment_requires_both_arms_and_distinguishes_pause(self):
        records = self.apply('experiment_examples', experiment)
        self.assertEqual(records[4]['decision'], 'insufficient_exposure')
        self.assertEqual(records[-1]['decision'], 'experiment_paused')
        self.assertTrue(store.replay(self.path)['verified'])

    def test_recovery_keeps_the_captured_goal_after_it_changes(self):
        records = self.apply('recovery_examples', recovery)
        self.assertEqual(records[0]['decision'], 'unresolved_resources')
        self.assertEqual(records[2]['resources'], 2)
        self.assertEqual(records[4]['resources'][1]['digest'], 'svc-b-v1')
        self.assertEqual(records[-1]['decision'], 'restore_denied')
        self.assertTrue(store.replay(self.path)['verified'])

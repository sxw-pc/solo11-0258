import json,tempfile,unittest
from pathlib import Path
import leadercourt
from leadercourt import lease,plan,takeover
from leadercourt.store import connect,one,replay
ROOT=Path(__file__).resolve().parents[1]
MODULES={'lease':lease,'plan':plan,'takeover':takeover}
def fixture(db,name,module):
    return [MODULES[x.get('subsystem',module)].run(db,x) for x in json.loads((ROOT/'fixtures'/name).read_text(encoding='utf8'))]
class LeaderBusiness(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.path=Path(self.tmp.name)/'state.sqlite';self.db=connect(self.path)
    def tearDown(self):self.db.close();self.tmp.cleanup()
    def base(self):fixture(self.db,'lease_normal.json','lease');fixture(self.db,'plan_normal.json','plan')
    def takeover(self):self.base();fixture(self.db,'takeover_normal.json','takeover')
    def test_six_fixtures_and_replay(self):
        self.takeover()
        self.assertEqual(fixture(self.db,'lease_failure.json','lease')[0]['decision'],'heartbeat_denied')
        fixture(self.db,'plan_failure.json','plan');fixture(self.db,'takeover_failure.json','takeover')
        self.assertEqual(one(self.db,"SELECT decision FROM handoff_reports WHERE id='handoff-1'")['decision'],'inherit')
        self.assertTrue(replay(self.path)['verified'])
    def test_fence_rejects_old_controller_heartbeat(self):
        self.base()
        self.assertEqual(lease.run(self.db,{'op':'elect','event_id':'e2','domain':'domain-a','term':2,'holder':'controller-b','at':21,'until':40})['decision'],'elected')
        self.assertEqual(lease.run(self.db,{'op':'heartbeat','event_id':'hb','id':'hb','domain':'domain-a','term':1,'holder':'controller-a','at':22,'until':50})['decision'],'heartbeat_denied')
        self.assertEqual(one(self.db,"SELECT state FROM fence_tokens WHERE domain_id='domain-a' AND term=1")['state'],'revoked')
        self.assertEqual(one(self.db,"SELECT state FROM fence_tokens WHERE domain_id='domain-a' AND term=2")['state'],'active')
        self.assertEqual(plan.run(self.db,{'op':'dispatch','event_id':'old','step':'step-2','holder':'controller-a','at':23})['decision'],'dispatch_denied')
    def test_predecessor_receipt_changes_next_step_eligibility(self):
        self.base()
        command={'op':'dispatch','event_id':'send2','step':'step-2','holder':'controller-a','at':11}
        self.assertEqual(plan.run(self.db,command)['decision'],'predecessor_unconfirmed')
        receipt={'op':'receipt','event_id':'r1','id':'r1','step':'step-1','term':1,'token':'domain-a:1:external-slot-a','effect':'applied'}
        self.assertEqual(takeover.run(self.db,receipt)['decision'],'effect_confirmed')
        self.assertEqual(plan.run(self.db,dict(command,event_id='send2-b'))['decision'],'dispatched')
    def test_target_revision_invalidates_unfinished_plan(self):
        self.base()
        result=plan.run(self.db,{'op':'desired','event_id':'d2','id':'revision-2','domain':'domain-a','resource':'svc-a','generation':2,'digest':'digest-v2'})
        self.assertEqual(result['decision'],'desired_recorded')
        self.assertEqual(one(self.db,"SELECT state FROM action_plans WHERE id='plan-a'")['state'],'stale')
        self.assertEqual(plan.run(self.db,{'op':'dispatch','event_id':'late','step':'step-2','holder':'controller-a','at':11})['decision'],'dispatch_denied')
    def test_domain_split_invalidates_plan_and_member_right(self):
        self.base()
        lease.run(self.db,{'op':'domain','event_id':'split','id':'domain-a','generation':2,'members':['svc-b']})
        self.assertEqual(one(self.db,"SELECT state FROM action_plans WHERE id='plan-a'")['state'],'stale')
        self.assertEqual(plan.run(self.db,{'op':'desired','event_id':'bad-d','id':'new-d','domain':'domain-a','resource':'svc-a','generation':2,'digest':'new'})['decision'],'desired_denied')
    def test_takeover_does_not_inherit_unproven_effect(self):
        self.base()
        lease.run(self.db,{'op':'elect','event_id':'e2','domain':'domain-a','term':2,'holder':'controller-b','at':21,'until':40})
        self.assertEqual(takeover.run(self.db,{'op':'open','event_id':'open','id':'case','step':'step-1','new_term':2,'holder':'controller-b','at':22})['known_effect'],'unknown')
        self.assertEqual(takeover.run(self.db,{'op':'resolve','event_id':'inherit','id':'case','holder':'controller-b','mode':'inherit','report':'report','at':23})['decision'],'inherit_unproven')
        self.assertEqual(one(self.db,"SELECT state FROM compensation_cases WHERE id='case'")['state'],'open')
    def test_late_old_receipt_can_be_reconciled_but_not_new_fence(self):
        self.base()
        lease.run(self.db,{'op':'elect','event_id':'e2','domain':'domain-a','term':2,'holder':'controller-b','at':21,'until':40})
        takeover.run(self.db,{'op':'open','event_id':'open','id':'case','step':'step-1','new_term':2,'holder':'controller-b','at':22})
        self.assertEqual(takeover.run(self.db,{'op':'receipt','event_id':'late-r','id':'late-r','step':'step-1','term':1,'token':'domain-a:1:external-slot-a','effect':'applied'})['decision'],'effect_confirmed')
        self.assertEqual(one(self.db,"SELECT receipt_id FROM compensation_cases WHERE id='case'")['receipt_id'],'late-r')
        self.assertEqual(takeover.run(self.db,{'op':'resolve','event_id':'resolve','id':'case','holder':'controller-b','mode':'inherit','report':'rep','at':23})['decision'],'takeover_complete')
    def test_compensation_needs_and_persists_receipt(self):
        self.base()
        takeover.run(self.db,{'op':'receipt','event_id':'r','id':'r','step':'step-1','term':1,'token':'domain-a:1:external-slot-a','effect':'applied'})
        lease.run(self.db,{'op':'elect','event_id':'e2','domain':'domain-a','term':2,'holder':'controller-b','at':21,'until':40})
        takeover.run(self.db,{'op':'open','event_id':'open','id':'case','step':'step-1','new_term':2,'holder':'controller-b','at':22})
        cmd={'op':'resolve','event_id':'resolve','id':'case','holder':'controller-b','mode':'compensate','report':'rep','at':23}
        self.assertEqual(takeover.run(self.db,cmd)['decision'],'compensation_unproven')
        self.assertEqual(takeover.run(self.db,dict(cmd,event_id='resolve2',compensation_receipt='undo-receipt'))['decision'],'takeover_complete')
        self.assertEqual(one(self.db,"SELECT compensation_receipt FROM compensation_cases WHERE id='case'")['compensation_receipt'],'undo-receipt')
    def test_inherit_rechecks_current_domain_membership_and_goal(self):
        self.base()
        takeover.run(self.db,{'op':'receipt','event_id':'r','id':'r','step':'step-1','term':1,'token':'domain-a:1:external-slot-a','effect':'applied'})
        lease.run(self.db,{'op':'elect','event_id':'e2','domain':'domain-a','term':2,'holder':'controller-b','at':21,'until':40})
        takeover.run(self.db,{'op':'open','event_id':'open','id':'case','step':'step-1','new_term':2,'holder':'controller-b','at':22})
        lease.run(self.db,{'op':'domain','event_id':'split','id':'domain-a','generation':2,'members':['svc-b']})
        cmd={'op':'resolve','event_id':'inherit','id':'case','holder':'controller-b','mode':'inherit','report':'rep','at':23}
        self.assertEqual(takeover.run(self.db,cmd)['decision'],'inherit_stale_context')
        self.assertEqual(one(self.db,"SELECT state FROM compensation_cases WHERE id='case'")['state'],'open')
    def test_inherit_rechecks_current_desired_revision(self):
        self.base()
        takeover.run(self.db,{'op':'receipt','event_id':'r','id':'r','step':'step-1','term':1,'token':'domain-a:1:external-slot-a','effect':'applied'})
        lease.run(self.db,{'op':'elect','event_id':'e2','domain':'domain-a','term':2,'holder':'controller-b','at':21,'until':40})
        takeover.run(self.db,{'op':'open','event_id':'open','id':'case','step':'step-1','new_term':2,'holder':'controller-b','at':22})
        plan.run(self.db,{'op':'desired','event_id':'new-goal','id':'revision-2','domain':'domain-a','resource':'svc-a','generation':2,'digest':'digest-v2'})
        self.assertEqual(takeover.run(self.db,{'op':'resolve','event_id':'inherit','id':'case','holder':'controller-b','mode':'inherit','report':'rep','at':23})['decision'],'inherit_stale_context')
    def test_wrong_effect_token_rejected(self):
        self.base()
        self.assertEqual(takeover.run(self.db,{'op':'receipt','event_id':'forged','id':'forged','step':'step-1','term':1,'token':'wrong','effect':'applied'})['decision'],'receipt_rejected')
    def test_event_identity_conflict(self):
        self.base()
        cmd={'op':'heartbeat','event_id':'hb','id':'hb','domain':'domain-a','term':1,'holder':'controller-a','at':15,'until':25}
        self.assertEqual(lease.run(self.db,cmd)['decision'],'renewed')
        self.assertEqual(lease.run(self.db,dict(cmd,until=26))['decision'],'event_identity_conflict')
    def test_module_source(self):self.assertEqual(Path(leadercourt.__file__).resolve().parents[1],ROOT)
print('module_file',leadercourt.__file__)

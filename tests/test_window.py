import json,tempfile,unittest
from pathlib import Path
from leadercourt import lease,plan,takeover,window
from leadercourt.store import connect,one,many,replay
ROOT=Path(__file__).resolve().parents[1]
MODULES={'lease':lease,'plan':plan,'takeover':takeover,'window':window}
OP_MODULE={'domain':'lease','elect':'lease','heartbeat':'lease','fence':'lease',
           'desired':'plan','plan':'plan','step':'plan','dispatch':'plan',
           'receipt':'takeover','resolve':'takeover',
           'slot_add':'window','change_add':'window','naive_greedy':'window',
           'authorize':'window','snapshot':'window','mark_fixed':'window'}
SKIP_LATE={'auth-drain','send-h-p1','elect-2','send-h-p2-old-term','late-receipt-h-p1',
           'goal-h2','plan-h2','h2-step-p1','h2-step-p2','h2-step-s','goal-l2','plan-l2',
           'l2-step-p','l2-step-s','ch-h2-add','ch-l2-add','auth-drain-2','snap-final',
           'snap-after-dispatch','snap-after-election','snap-after-receipt','win-2-auth-drain'}
def run(db,x):return MODULES[x.get('subsystem',OP_MODULE.get(x['op'],'takeover'))].run(db,x)
def load_fixture(name):return json.loads((ROOT/'fixtures'/name).read_text(encoding='utf8'))
def build_base(db):
    for x in load_fixture('window_scenario.json'):
        if x['event_id'] not in SKIP_LATE:run(db,x)
class WindowBase(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.path=Path(self.tmp.name)/'state.sqlite';self.db=connect(self.path)
        build_base(self.db)
    def tearDown(self):self.db.close();self.tmp.cleanup()
    def slot_states(self,win):
        return {r['id']:r['state'] for r in many(self.db,'SELECT id,state FROM maintenance_slots WHERE window_id=? ORDER BY position',(win,))}
    def group_of(self,sid):return one(self.db,'SELECT fault_group FROM maintenance_slots WHERE id=?',(sid,))['fault_group']
    def authorize(self,mode,com,**kw):
        ev={'op':'authorize','event_id':com,'window':'win-1','commitment':com,'mode':mode,'term':1,'holder':'controller-a','at':12}
        ev.update(kw);return window.run(self.db,ev)
class WholeGroupCommitment(WindowBase):
    def test_drain_authorizes_both_changes_with_backup_slot(self):
        r=self.authorize('drain','com-drain')
        self.assertEqual(r['decision'],'committed')
        self.assertEqual(sorted(s['change'] for s in r['signed']),['ch-H','ch-L'])
        h=next(s for s in r['signed'] if s['change']=='ch-H')
        roles={a['role']:a['slot'] for a in h['allocation']}
        self.assertNotEqual(self.group_of(roles['successor']),self.group_of(roles['backup']))
        sp=one(self.db,'SELECT position FROM maintenance_slots WHERE id=?',(roles['successor'],))['position']
        bp=one(self.db,'SELECT position FROM maintenance_slots WHERE id=?',(roles['backup'],))['position']
        self.assertEqual(bp,sp+1)
        all_slots=[a['slot'] for s in r['signed'] for a in s['allocation']]
        self.assertEqual(len(all_slots),len(set(all_slots)))
        self.assertEqual(r['unsigned'],[])
    def test_reserve_authorizes_only_high_priority_change(self):
        r=self.authorize('reserve','com-reserve',reserve_group='G1')
        self.assertEqual(r['decision'],'committed')
        self.assertEqual([s['change'] for s in r['signed']],['ch-H'])
        self.assertEqual([(u['change'],u['constraint']) for u in r['unsigned']],[('ch-L','reserve_group_protected')])
        self.assertTrue(any(self.group_of(sid)=='G1' for sid,st in self.slot_states('win-1').items() if st=='free'))
    def test_priority_ordering_prefers_high_priority_when_space_runs_out(self):
        # restrict G1 to two slots: ch-L needs a pred+successor pair, impossible
        self.db.execute("UPDATE maintenance_slots SET fault_group='G3' WHERE id='s6'")
        r=self.authorize('drain','com-tight')
        self.assertEqual([s['change'] for s in r['signed']],['ch-H'])
        self.assertTrue(any(u['change']=='ch-L' for u in r['unsigned']))
        self.assertIn(next(u['constraint'] for u in r['unsigned'] if u['change']=='ch-L'),
                      ('no_successor_slot','higher_priority_takes_precedence'))
    def test_naive_greedy_violates_backup_and_fixed_point_rules(self):
        ng=window.run(self.db,{'op':'naive_greedy','event_id':'ng1','window':'win-1'})['preview']
        self.assertIn('backup_same_fault_group',[v['rule'] for v in ng['violations']])
        ng2=window.run(self.db,{'op':'naive_greedy','event_id':'ng2','window':'win-2'})['preview']
        self.assertIn('fixed_or_inflight_slot_taken',[v['rule'] for v in ng2['violations']])
        # the correct solver schedules win-2 around the fixed predecessor m1
        ok=window.run(self.db,{'op':'authorize','event_id':'fix-com','window':'win-2','commitment':'fix-com',
                               'mode':'drain','term':1,'holder':'controller-a','at':12})
        pred_slots=[a['slot'] for a in ok['signed'][0]['allocation'] if a['role']=='predecessor']
        self.assertEqual(pred_slots[0],'m1')  # fixed confirmed predecessor stays at its locked slot
    def test_solver_chooses_slots_not_configuration(self):
        r=self.authorize('drain','c1')
        # no change input names a slot; every slot in the answer comes from the window pool
        pool={s['id'] for s in many(self.db,'SELECT id FROM maintenance_slots WHERE window_id=?',('win-1',))}
        for s in r['signed']:
            for a in s['allocation']:self.assertIn(a['slot'],pool)
    def test_failed_predecessor_blocks_its_change_with_real_reason(self):
        self.db.execute("UPDATE action_steps SET state='failed' WHERE id='h-p1'")
        r=self.authorize('drain','c-fail')
        self.assertEqual([s['change'] for s in r['signed']],['ch-L'])
        self.assertEqual([(u['change'],u['constraint']) for u in r['unsigned']],[('ch-H','predecessor_failed')])
    def test_authorization_is_fenced_by_leadership(self):
        r=window.run(self.db,{'op':'authorize','event_id':'intr','window':'win-1','commitment':'c-intr',
                              'mode':'drain','term':1,'holder':'intruder','at':12})
        self.assertEqual(r['decision'],'fenced_authorization')
    def test_second_authorization_only_covers_remaining_backlog(self):
        first=self.authorize('drain','c1')
        self.assertEqual(len(first['signed']),2)
        second=window.run(self.db,{'op':'authorize','event_id':'c2','window':'win-1','commitment':'c2',
                                   'mode':'drain','term':1,'holder':'controller-a','at':12})
        self.assertEqual(second['decision'],'nothing_signable')
        self.assertEqual(second['signed'],[])
class DispatchAndTermFencing(WindowBase):
    def _drain_and_dispatch(self):
        self.authorize('drain','com-drain')
        return plan.run(self.db,{'op':'dispatch','event_id':'send','step':'h-p1','holder':'controller-a','at':13})
    def test_dispatch_requires_held_slot_and_marks_it_in_flight(self):
        out=self._drain_and_dispatch()
        self.assertEqual(out['decision'],'dispatched'); self.assertIsNotNone(out['slot'])
        self.assertEqual(self.slot_states('win-1')[out['slot']],'in_flight')
    def test_unmanaged_step_dispatch_governed_only_by_term_fence(self):
        # a step with no window allocation still dispatches under term/fence rules
        out=plan.run(self.db,{'op':'dispatch','event_id':'free-step','step':'l-p','holder':'controller-a','at':13})
        self.assertEqual(out['decision'],'dispatched'); self.assertIsNone(out['slot'])
    def test_term_switch_releases_held_but_keeps_inflight_occupied(self):
        self._drain_and_dispatch()
        before=self.slot_states('win-1')
        self.assertEqual(before['s0'],'in_flight'); self.assertEqual(before['s1'],'held')
        lease.run(self.db,{'op':'elect','event_id':'e2','domain':'domain-a','term':2,'holder':'controller-b','at':21,'until':80})
        after=self.slot_states('win-1')
        self.assertEqual(after['s0'],'in_flight')
        self.assertEqual(after['s1'],'free')
        self.assertEqual(one(self.db,"SELECT state FROM maintenance_commitments WHERE id='com-drain'")['state'],'released')
    def test_old_term_commitment_blocks_dispatch_after_election(self):
        self._drain_and_dispatch()
        lease.run(self.db,{'op':'elect','event_id':'e2','domain':'domain-a','term':2,'holder':'controller-b','at':21,'until':80})
        # the stale old-term plan is refused outright
        out=plan.run(self.db,{'op':'dispatch','event_id':'old-com','step':'h-p2','holder':'controller-b','at':22})
        self.assertEqual(out['decision'],'dispatch_denied')
        # commitment fence with a live term: the released commitment belongs to
        # term 1 while the current holder serves term 2.
        db=self.db
        db.execute("UPDATE action_plans SET term=2,state='planned' WHERE id='plan-high'")
        db.execute("UPDATE leadership_terms SET state='active' WHERE domain_id='domain-a' AND term=2")
        out2=plan.run(db,{'op':'dispatch','event_id':'cf','step':'h-p2','holder':'controller-b','at':22})
        self.assertEqual(out2['decision'],'commitment_fenced')
    def test_late_receipt_settles_in_flight_slot_and_unblocks_recompute(self):
        self._drain_and_dispatch()
        lease.run(self.db,{'op':'elect','event_id':'e2','domain':'domain-a','term':2,'holder':'controller-b','at':21,'until':80})
        rcpt=takeover.run(self.db,{'op':'receipt','event_id':'late','id':'late','step':'h-p1','term':1,
                                   'token':'domain-a:1:high-pred-1','effect':'applied'})
        self.assertEqual(rcpt['decision'],'effect_confirmed')
        self.assertEqual(self.slot_states('win-1')['s0'],'used')
        ch=next(c for c in window._load(self.db,'win-1')['changes'] if c['id']=='ch-H')
        self.assertEqual(ch['fixed_slots'],['s0'])
    def test_recompute_after_handoff_reserves_one_g1_slot(self):
        self._drain_and_dispatch()
        lease.run(self.db,{'op':'elect','event_id':'e2','domain':'domain-a','term':2,'holder':'controller-b','at':21,'until':80})
        takeover.run(self.db,{'op':'receipt','event_id':'late','id':'late','step':'h-p1','term':1,
                              'token':'domain-a:1:high-pred-1','effect':'applied'})
        for ev in load_fixture('window_scenario.json'):
            if ev['event_id'] in ('goal-h2','plan-h2','h2-step-p1','h2-step-p2','h2-step-s',
                                  'goal-l2','plan-l2','l2-step-p','l2-step-s','ch-h2-add','ch-l2-add'):
                run(self.db,ev)
        r=window.run(self.db,{'op':'authorize','event_id':'r2','window':'win-1','commitment':'com-r2',
                              'mode':'reserve','reserve_group':'G1','term':2,'holder':'controller-b','at':24})
        self.assertTrue(all(s['change']=='ch-H2' for s in r['signed']))
        self.assertTrue(any(self.group_of(sid)=='G1' for sid,st in self.slot_states('win-1').items() if st=='free'))
        # old-term changes are reported with the real reason they cannot be re-signed
        self.assertIn(('ch-H','commitment_released_by_term_change'),
                      [(u['change'],u['constraint']) for u in r['unsigned']])
class ReplayAndDeterminism(unittest.TestCase):
    def test_full_scenario_replays_identically(self):
        tmp=tempfile.TemporaryDirectory();path=Path(tmp.name)/'state.sqlite';db=connect(path)
        for x in load_fixture('window_scenario.json'):run(db,x)
        db.close()
        report=replay(path)
        self.assertTrue(report['verified'],report['differences'])
        tmp.cleanup()
    def test_same_event_id_replays_to_recorded_decision(self):
        tmp=tempfile.TemporaryDirectory();path=Path(tmp.name)/'state.sqlite';db=connect(path)
        build_base(db)
        cmd={'op':'authorize','event_id':'same','window':'win-1','commitment':'com-x','mode':'drain','term':1,'holder':'controller-a','at':12}
        first=window.run(db,cmd)
        # identical payload returns the recorded decision; a changed payload conflicts
        self.assertEqual(window.run(db,dict(cmd)),first)
        self.assertEqual(window.run(db,dict(cmd,mode='reserve',reserve_group='G1'))['decision'],'event_identity_conflict')
        db.close();tmp.cleanup()
if __name__=='__main__':unittest.main()

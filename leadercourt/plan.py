from .store import act,one,many
from .lease import current

def handle(db,x):
    op=x['op']
    if op=='desired':
        domain=one(db,'SELECT * FROM domains WHERE id=?',(x['domain'],))
        member=one(db,'SELECT 1 FROM domain_members WHERE domain_id=? AND resource=?',(x['domain'],x['resource']))
        if not domain or not member or not x['digest']:return {'decision':'desired_denied'}
        prior=one(db,'SELECT MAX(generation) gen FROM desired_revisions WHERE domain_id=? AND resource=?',(x['domain'],x['resource']))
        if prior['gen'] is not None and x['generation']<=prior['gen']:return {'decision':'stale_desired'}
        db.execute('INSERT INTO desired_revisions VALUES(?,?,?,?,?)',(x['id'],x['domain'],x['resource'],x['generation'],x['digest']))
        db.execute("UPDATE action_plans SET state='stale' WHERE revision_id IN (SELECT id FROM desired_revisions WHERE domain_id=? AND resource=? AND generation<?) AND state IN ('planned','partial')",(x['domain'],x['resource'],x['generation']))
        return {'decision':'desired_recorded'}
    if op=='plan':
        term=current(db,x['domain'],x['at']); revision=one(db,'SELECT * FROM desired_revisions WHERE id=?',(x['revision'],))
        if not term or term['holder']!=x['holder'] or term['term']!=x['term'] or not revision or revision['domain_id']!=x['domain']:
            return {'decision':'plan_denied'}
        latest=one(db,'SELECT MAX(generation) gen FROM desired_revisions WHERE domain_id=? AND resource=?',(revision['domain_id'],revision['resource']))
        if latest['gen']!=revision['generation']:return {'decision':'stale_goal'}
        db.execute('INSERT INTO action_plans VALUES(?,?,?,?,?)',(x['id'],x['domain'],x['term'],x['revision'],'planned'))
        return {'decision':'planned'}
    if op=='step':
        plan=one(db,'SELECT * FROM action_plans WHERE id=?',(x['plan'],))
        if not plan or plan['state']!='planned' or x.get('depends')==x['id']:return {'decision':'step_denied'}
        if x.get('depends') and not one(db,'SELECT 1 FROM action_steps WHERE id=? AND plan_id=?',(x['depends'],x['plan'])):return {'decision':'missing_predecessor'}
        if one(db,'SELECT 1 FROM action_steps WHERE plan_id=? AND action_key=?',(x['plan'],x['key'])):return {'decision':'duplicate_action_key'}
        db.execute('INSERT INTO action_steps VALUES(?,?,?,?,?,?)',(x['id'],x['plan'],x['key'],x.get('depends'),'planned',None))
        return {'decision':'step_added'}
    if op=='dispatch':
        step=one(db,'SELECT * FROM action_steps WHERE id=?',(x['step'],)); p=one(db,'SELECT * FROM action_plans WHERE id=?',(step['plan_id'],)) if step else None
        if not p or p['state'] not in ('planned','partial') or step['state']!='planned':return {'decision':'dispatch_denied'}
        term=current(db,p['domain_id'],x['at'])
        if not term or term['term']!=p['term'] or term['holder']!=x['holder']:return {'decision':'fenced_dispatch'}
        alloc=one(db,'''SELECT ca.*,ms.state AS slot_state,mc.term AS commitment_term,mc.state AS commitment_state
                        FROM commitment_allocations ca
                        JOIN maintenance_slots ms ON ms.id=ca.slot_id
                        JOIN maintenance_commitments mc ON mc.id=ca.commitment_id
                        WHERE ca.action_step_id=?''',(step['id'],))
        if alloc and (alloc['commitment_term']!=p['term'] or alloc['commitment_state']!='committed'):
            return {'decision':'commitment_fenced'}
        fence=one(db,"SELECT * FROM fence_tokens WHERE domain_id=? AND term=? AND state='active'",(p['domain_id'],p['term']))
        if not fence or fence['holder']!=x['holder']:
            return {'decision':'fence_token_invalid'}
        rev=one(db,'SELECT * FROM desired_revisions WHERE id=?',(p['revision_id'],))
        latest=one(db,'SELECT MAX(generation) gen FROM desired_revisions WHERE domain_id=? AND resource=?',(rev['domain_id'],rev['resource']))
        if latest['gen']!=rev['generation']:return {'decision':'goal_changed'}
        if step['depends']:
            prev=one(db,'SELECT * FROM action_steps WHERE id=?',(step['depends'],))
            if not prev or prev['state']!='confirmed':return {'decision':'predecessor_unconfirmed'}
        if alloc and alloc['slot_state'] not in ('held','in_flight'):
            return {'decision':'slot_not_available'}
        token=f"{p['domain_id']}:{p['term']}:{step['action_key']}"
        db.execute("UPDATE action_steps SET state='dispatched',token=? WHERE id=?",(token,step['id']))
        db.execute("UPDATE action_plans SET state='partial' WHERE id=?",(p['id'],))
        if alloc:
            db.execute("UPDATE maintenance_slots SET state='in_flight' WHERE id=? AND state='held'",(alloc['slot_id'],))
        return {'decision':'dispatched','token':token,'slot':alloc['slot_id'] if alloc else None}
    return {'decision':'unknown_operation'}
def run(db,x):return act(db,'plan',x,handle)

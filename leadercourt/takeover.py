from .store import act,one,many
from .lease import current

def handle(db,x):
    op=x['op']
    if op=='receipt':
        step=one(db,'SELECT * FROM action_steps WHERE id=?',(x['step'],))
        p=one(db,'SELECT * FROM action_plans WHERE id=?',(step['plan_id'],)) if step else None
        if not p or step['state']!='dispatched' or x['term']!=p['term'] or x['token']!=step['token'] or x['effect'] not in ('applied','failed'):
            return {'decision':'receipt_rejected'}
        db.execute('INSERT INTO external_receipts VALUES(?,?,?,?,?,?)',(x['id'],x['step'],x['term'],x['token'],x['effect'],'verified'))
        db.execute("UPDATE compensation_cases SET receipt_id=? WHERE step_id=? AND state='open' AND receipt_id IS NULL",(x['id'],x['step']))
        if x['effect']=='applied':
            db.execute("UPDATE action_steps SET state='confirmed' WHERE id=?",(x['step'],))
        else:db.execute("UPDATE action_steps SET state='failed' WHERE id=?",(x['step'],))
        db.execute("UPDATE maintenance_slots SET state='used' WHERE id=(SELECT ca.slot_id FROM commitment_allocations ca WHERE ca.action_step_id=?) AND state='in_flight'",(x['step'],))
        return {'decision':'effect_confirmed' if x['effect']=='applied' else 'effect_failed'}
    if op=='open':
        step=one(db,'SELECT * FROM action_steps WHERE id=?',(x['step'],))
        p=one(db,'SELECT * FROM action_plans WHERE id=?',(step['plan_id'],)) if step else None
        term=current(db,p['domain_id'],x['at']) if p else None
        if not p or not term or term['term']!=x['new_term'] or term['holder']!=x['holder'] or p['term']>=term['term'] or step['state'] not in ('dispatched','confirmed','failed'):
            return {'decision':'takeover_denied'}
        if one(db,"SELECT 1 FROM compensation_cases WHERE step_id=? AND state IN ('open','complete')",(x['step'],)):
            return {'decision':'already_taken_over'}
        receipt=one(db,"SELECT * FROM external_receipts WHERE step_id=? AND status='verified' ORDER BY id DESC LIMIT 1",(x['step'],))
        db.execute('INSERT INTO compensation_cases VALUES(?,?,?,?,?,?,?)',(x['id'],x['step'],term['term'],None,'open',receipt['id'] if receipt else None,None))
        return {'decision':'takeover_open','known_effect':receipt['effect'] if receipt else 'unknown'}
    if op=='resolve':
        case=one(db,'SELECT * FROM compensation_cases WHERE id=?',(x['id'],))
        step=one(db,'SELECT * FROM action_steps WHERE id=?',(case['step_id'],)) if case else None
        p=one(db,'SELECT * FROM action_plans WHERE id=?',(step['plan_id'],)) if step else None
        term=current(db,p['domain_id'],x['at']) if p else None
        if not case or case['state']!='open' or not term or term['term']!=case['new_term'] or term['holder']!=x['holder'] or x['mode'] not in ('inherit','compensate','isolate'):
            return {'decision':'resolution_denied'}
        receipt=one(db,'SELECT * FROM external_receipts WHERE id=?',(case['receipt_id'],)) if case['receipt_id'] else None
        if x['mode']=='inherit' and (not receipt or receipt['effect']!='applied'):
            return {'decision':'inherit_unproven'}
        if x['mode']=='inherit':
            revision=one(db,'SELECT * FROM desired_revisions WHERE id=?',(p['revision_id'],))
            member=one(db,'SELECT 1 FROM domain_members WHERE domain_id=? AND resource=?',(p['domain_id'],revision['resource'])) if revision else None
            latest=one(db,'SELECT MAX(generation) generation FROM desired_revisions WHERE domain_id=? AND resource=?',(p['domain_id'],revision['resource'])) if revision else None
            if not member or not latest or latest['generation']!=revision['generation']:
                return {'decision':'inherit_stale_context'}
        if x['mode']=='compensate' and (not receipt or receipt['effect']!='applied' or not x.get('compensation_receipt')):
            return {'decision':'compensation_unproven'}
        db.execute('UPDATE compensation_cases SET mode=?,state=?,compensation_receipt=? WHERE id=?',(x['mode'],'isolated' if x['mode']=='isolate' else 'complete',x.get('compensation_receipt'),x['id']))
        db.execute('INSERT INTO handoff_reports VALUES(?,?,?,?,?)',(x['report'],p['domain_id'],term['term'],x['mode'],case['id']))
        return {'decision':'isolated' if x['mode']=='isolate' else 'takeover_complete','mode':x['mode']}
    return {'decision':'unknown_operation'}
def run(db,x):return act(db,'takeover',x,handle)

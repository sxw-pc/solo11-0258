from .store import act,one,many
from .lease import current
from . import replica_pool

def handle(db,x):
    op=x['op']
    if op=='receipt':
        step=one(db,'SELECT * FROM action_steps WHERE id=?',(x['step'],))
        p=one(db,'SELECT * FROM action_plans WHERE id=?',(step['plan_id'],)) if step else None
        main_ok=bool(p and step['state']=='dispatched' and x['term']==p['term'] and x['token']==step['token'] and x['effect'] in ('applied','failed'))
        # 副本演练的新入口：借入可能关联一个不在 action_steps 队列里的 step。
        # 主路径不接受时，只有“确有该副本借入登记”才把回执落到副本侧，
        # 绝不影响既有队列，也不给旧动作补写任何标签。
        replica_req=one(db,'SELECT * FROM replica_requests WHERE step_id=?',(x['step'],))
        if not main_ok and not replica_req:
            return {'decision':'receipt_rejected'}
        if main_ok:
            db.execute('INSERT INTO external_receipts VALUES(?,?,?,?,?,?)',(x['id'],x['step'],x['term'],x['token'],x['effect'],'verified'))
            db.execute("UPDATE compensation_cases SET receipt_id=? WHERE step_id=? AND state='open' AND receipt_id IS NULL",(x['id'],x['step']))
            if x['effect']=='applied':
                db.execute("UPDATE action_steps SET state='confirmed' WHERE id=?",(x['step'],))
            else:db.execute("UPDATE action_steps SET state='failed' WHERE id=?",(x['step'],))
        else:
            db.execute('INSERT INTO external_receipts VALUES(?,?,?,?,?,?)',(x['id'],x['step'],x['term'],x['token'],x['effect'],'verified'))
        # 副本侧：真实回执只能作用于有外端证据的借入；迟到的旧确认不能
        # 为已关停批次重建可消费副本。
        replica_view=replica_pool.attach_receipt(db,x)
        if not main_ok:
            return {'decision':'replica_receipt_recorded','replica':replica_view}
        result={'decision':'effect_confirmed' if x['effect']=='applied' else 'effect_failed'}
        if replica_view:result['replica']=replica_view
        return result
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
        if x['mode']=='inherit' and not replica_pool.inherit_proven(db,step['id']):
            # 新路径的可归还/可继承副本必须有外端真实证据，回执本身不够。
            return {'decision':'inherit_unproven'}
        if x['mode']=='inherit':
            revision=one(db,'SELECT * FROM desired_revisions WHERE id=?',(p['revision_id'],))
            member=one(db,'SELECT 1 FROM domain_members WHERE domain_id=? AND resource=?',(p['domain_id'],revision['resource'])) if revision else None
            latest=one(db,'SELECT MAX(generation) generation FROM desired_revisions WHERE domain_id=? AND resource=?',(p['domain_id'],revision['resource'])) if revision else None
            if not member or not latest or latest['generation']!=revision['generation']:
                return {'decision':'inherit_stale_context'}
        if x['mode']=='compensate' and (not receipt or receipt['effect']!='applied' or not x.get('compensation_receipt')):
            return {'decision':'compensation_unproven'}
        if x['mode']=='compensate' and not replica_pool.compensation_proven(db,step['id'],x.get('compensation_receipt')):
            # 归还必须有实测弹出证据，不能只凭一个补偿回执号宣称已还。
            return {'decision':'compensation_unproven'}
        db.execute('UPDATE compensation_cases SET mode=?,state=?,compensation_receipt=? WHERE id=?',(x['mode'],'isolated' if x['mode']=='isolate' else 'complete',x.get('compensation_receipt'),x['id']))
        db.execute('INSERT INTO handoff_reports VALUES(?,?,?,?,?)',(x['report'],p['domain_id'],term['term'],x['mode'],case['id']))
        return {'decision':'isolated' if x['mode']=='isolate' else 'takeover_complete','mode':x['mode']}
    return {'decision':'unknown_operation'}
def run(db,x):return act(db,'takeover',x,handle)

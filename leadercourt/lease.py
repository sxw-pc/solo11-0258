from .store import act,one,many

def current(db,domain,at):
    return one(db,"SELECT * FROM leadership_terms WHERE domain_id=? AND state='active' AND until_ts>=? ORDER BY term DESC LIMIT 1",(domain,at))
def handle(db,x):
    op=x['op']
    if op=='domain':
        old=one(db,'SELECT * FROM domains WHERE id=?',(x['id'],))
        if old and x['generation']<=old['generation']:return {'decision':'stale_domain'}
        if not x['members'] or len(set(x['members']))!=len(x['members']):return {'decision':'invalid_members'}
        db.execute('INSERT INTO domains VALUES(?,?,?) ON CONFLICT(id) DO UPDATE SET generation=excluded.generation,state=excluded.state',(x['id'],x['generation'],'active'))
        db.execute('DELETE FROM domain_members WHERE domain_id=?',(x['id'],))
        db.executemany('INSERT INTO domain_members VALUES(?,?)',[(x['id'],m) for m in x['members']])
        if old:
            db.execute("UPDATE action_plans SET state='stale' WHERE domain_id=? AND state IN ('planned','partial')",(x['id'],))
        return {'decision':'domain_recorded'}
    if op=='elect':
        domain=one(db,'SELECT * FROM domains WHERE id=?',(x['domain'],))
        prior=one(db,'SELECT MAX(term) term FROM leadership_terms WHERE domain_id=?',(x['domain'],))
        if not domain or x['until']<=x['at'] or x['term']<=(prior['term'] or 0):return {'decision':'election_denied'}
        incumbent=current(db,x['domain'],x['at'])
        if incumbent:return {'decision':'term_still_live'}
        db.execute("UPDATE leadership_terms SET state='expired' WHERE domain_id=? AND state='active'",(x['domain'],))
        db.execute("UPDATE fence_tokens SET state='revoked' WHERE domain_id=? AND state='active'",(x['domain'],))
        db.execute('INSERT INTO leadership_terms VALUES(?,?,?,?,?)',(x['domain'],x['term'],x['holder'],x['until'],'active'))
        db.execute('INSERT INTO fence_tokens VALUES(?,?,?,?,?)',(x['domain'],x['term'],x['holder'],f"{x['domain']}:{x['term']}:{x['holder']}",'active'))
        db.execute("UPDATE action_plans SET state='stale' WHERE domain_id=? AND term<? AND state IN ('planned','partial')",(x['domain'],x['term']))
        from . import window
        window.release_term(db,x['domain'],x['term'])
        return {'decision':'elected','fence':x['term']}
    if op=='heartbeat':
        term=current(db,x['domain'],x['at'])
        if not term or term['term']!=x['term'] or term['holder']!=x['holder'] or x['until']<=term['until_ts']:
            return {'decision':'heartbeat_denied'}
        db.execute('INSERT INTO heartbeats VALUES(?,?,?,?,?,?)',(x['id'],x['domain'],x['term'],x['holder'],x['at'],x['until']))
        db.execute('UPDATE leadership_terms SET until_ts=? WHERE domain_id=? AND term=?',(x['until'],x['domain'],x['term']))
        return {'decision':'renewed'}
    if op=='fence':
        term=one(db,'SELECT * FROM leadership_terms WHERE domain_id=? AND term=?',(x['domain'],x['term']))
        if not term or term['holder']!=x['holder'] or term['state']!='active':return {'decision':'fence_denied'}
        db.execute("UPDATE leadership_terms SET state='fenced' WHERE domain_id=? AND term=?",(x['domain'],x['term']))
        db.execute("UPDATE fence_tokens SET state='revoked' WHERE domain_id=? AND term=?",(x['domain'],x['term']))
        db.execute("UPDATE action_plans SET state='stale' WHERE domain_id=? AND term=? AND state IN ('planned','partial')",(x['domain'],x['term']))
        from . import window
        window.release_term(db,x['domain'],term['term']+1)
        return {'decision':'fenced'}
    return {'decision':'unknown_operation'}
def run(db,x):return act(db,'lease',x,handle)

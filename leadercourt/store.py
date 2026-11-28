import json,sqlite3
from contextlib import contextmanager

SCHEMA='''
CREATE TABLE IF NOT EXISTS domains(id TEXT PRIMARY KEY,generation INTEGER,state TEXT);
CREATE TABLE IF NOT EXISTS domain_members(domain_id TEXT,resource TEXT,PRIMARY KEY(domain_id,resource));
CREATE TABLE IF NOT EXISTS leadership_terms(domain_id TEXT,term INTEGER,holder TEXT,until_ts INTEGER,state TEXT,PRIMARY KEY(domain_id,term));
CREATE TABLE IF NOT EXISTS fence_tokens(domain_id TEXT,term INTEGER,holder TEXT,token TEXT,state TEXT,PRIMARY KEY(domain_id,term));
CREATE TABLE IF NOT EXISTS heartbeats(id TEXT PRIMARY KEY,domain_id TEXT,term INTEGER,holder TEXT,at INTEGER,until_ts INTEGER);
CREATE TABLE IF NOT EXISTS desired_revisions(id TEXT PRIMARY KEY,domain_id TEXT,resource TEXT,generation INTEGER,digest TEXT);
CREATE TABLE IF NOT EXISTS action_plans(id TEXT PRIMARY KEY,domain_id TEXT,term INTEGER,revision_id TEXT,state TEXT);
CREATE TABLE IF NOT EXISTS action_steps(id TEXT PRIMARY KEY,plan_id TEXT,action_key TEXT,depends TEXT,state TEXT,token TEXT);
CREATE TABLE IF NOT EXISTS external_receipts(id TEXT PRIMARY KEY,step_id TEXT,term INTEGER,token TEXT,effect TEXT,status TEXT);
CREATE TABLE IF NOT EXISTS compensation_cases(id TEXT PRIMARY KEY,step_id TEXT,new_term INTEGER,mode TEXT,state TEXT,receipt_id TEXT,compensation_receipt TEXT);
CREATE TABLE IF NOT EXISTS handoff_reports(id TEXT PRIMARY KEY,domain_id TEXT,new_term INTEGER,decision TEXT,case_id TEXT);
CREATE TABLE IF NOT EXISTS replica_pools(pool_id TEXT PRIMARY KEY,scope TEXT,baseline INTEGER,state TEXT);
CREATE TABLE IF NOT EXISTS replica_batches(batch_id TEXT PRIMARY KEY,quota INTEGER,state TEXT);
CREATE TABLE IF NOT EXISTS replica_requests(req_id TEXT PRIMARY KEY,pool_id TEXT,party TEXT,kind TEXT,batch_id TEXT,step_id TEXT,state TEXT,device_ordinal INTEGER,receipt_id TEXT,note TEXT);
CREATE TABLE IF NOT EXISTS replica_observations(obs_id TEXT PRIMARY KEY,pool_id TEXT,serving INTEGER,at INTEGER,req_id TEXT,note TEXT);
CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY AUTOINCREMENT,subsystem TEXT,event_id TEXT UNIQUE,payload TEXT,result TEXT);
'''
TABLES=['domains','domain_members','leadership_terms','fence_tokens','heartbeats','desired_revisions','action_plans','action_steps','external_receipts','compensation_cases','handoff_reports','replica_pools','replica_batches','replica_requests','replica_observations']
def connect(path):
    db=sqlite3.connect(path,isolation_level=None);db.row_factory=sqlite3.Row;db.execute('PRAGMA busy_timeout=5000');db.executescript(SCHEMA);return db
def one(db,sql,args=()):
    row=db.execute(sql,args).fetchone();return dict(row) if row else None
def many(db,sql,args=()):return [dict(row) for row in db.execute(sql,args)]
@contextmanager
def transaction(db):
    db.execute('BEGIN IMMEDIATE')
    try:yield;db.execute('COMMIT')
    except Exception:db.execute('ROLLBACK');raise
def act(db,subsystem,x,handler):
    body=json.dumps(x,ensure_ascii=False,sort_keys=True)
    with transaction(db):
        old=one(db,'SELECT * FROM events WHERE event_id=?',(x['event_id'],))
        if old:return json.loads(old['result']) if old['payload']==body else {'decision':'event_identity_conflict'}
        result=handler(db,x)
        db.execute('INSERT INTO events(subsystem,event_id,payload,result) VALUES(?,?,?,?)',(subsystem,x['event_id'],body,json.dumps(result,sort_keys=True,ensure_ascii=False)))
        return result
def replay(path):
    from . import lease,plan,takeover,replica_pool
    a=connect(path);b=connect(':memory:');handlers={'lease':lease.run,'plan':plan.run,'takeover':takeover.run,'replica':replica_pool.run};bad=[]
    events=many(a,'SELECT * FROM events ORDER BY seq')
    for n,e in enumerate(events,1):
        got=handlers[e['subsystem']](b,json.loads(e['payload']))
        if got!=json.loads(e['result']):bad.append({'event':n})
    for table in TABLES:
        if [tuple(r) for r in a.execute('SELECT * FROM '+table+' ORDER BY rowid')]!=[tuple(r) for r in b.execute('SELECT * FROM '+table+' ORDER BY rowid')]:bad.append({'table':table})
    a.close();b.close();return {'events':len(events),'verified':not bad,'differences':bad}

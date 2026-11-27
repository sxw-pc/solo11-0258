import argparse,json
from pathlib import Path
from .store import connect,replay,many
from . import lease,plan,takeover,window
MODULES={'lease':lease,'plan':plan,'takeover':takeover,'window':window}
OP_MODULE={'domain':'lease','elect':'lease','heartbeat':'lease','fence':'lease',
           'desired':'plan','plan':'plan','step':'plan','dispatch':'plan',
           'receipt':'takeover','resolve':'takeover',
           'slot_add':'window','change_add':'window','naive_greedy':'window','authorize':'window','snapshot':'window'}
def module_of(x):
    return MODULES[x['subsystem']] if 'subsystem' in x else MODULES[OP_MODULE.get(x['op'],'takeover')]
def run_fixture(db,path,default):
    return [MODULES[x.get('subsystem',default)].run(db,x) for x in json.loads(path.read_text(encoding='utf8'))]
def main():
    p=argparse.ArgumentParser();p.add_argument('command',choices=['lease','plan','takeover','window','demo','scenario','replay','report']);p.add_argument('--db',default='demo.sqlite');p.add_argument('--fixture');a=p.parse_args()
    if a.command=='replay':result=replay(a.db)
    else:
        db=connect(a.db)
        if a.command=='report':result=many(db,'SELECT * FROM events ORDER BY seq')
        elif a.command=='scenario':
            if not a.fixture:p.error('--fixture required')
            result=[]
            for x in json.loads(Path(a.fixture).read_text(encoding='utf8')):
                result.append({'event_id':x['event_id'],'outcome':module_of(x).run(db,x)})
        else:
            paths=([Path('fixtures')/n for n in ['lease_normal.json','plan_normal.json','takeover_normal.json','lease_failure.json','plan_failure.json','takeover_failure.json']] if a.command=='demo' else [Path(a.fixture)] if a.fixture else [])
            if not paths:p.error('--fixture required')
            result=[]
            for path in paths:
                default=path.name.split('_')[0] if a.command=='demo' else a.command
                result.append({'fixture':str(path),'outcomes':run_fixture(db,path,default)})
        db.close()
    print(json.dumps(result,ensure_ascii=False,indent=2))
    if a.command=='replay' and not result['verified']:raise SystemExit(2)
if __name__=='__main__':main()

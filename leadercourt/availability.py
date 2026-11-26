"""Availability accounting for a simulated regional control plane."""
from .store import act, many, one

SCHEMA = '''
CREATE TABLE IF NOT EXISTS availability_budgets(
  id TEXT PRIMARY KEY, domain TEXT NOT NULL, start INTEGER NOT NULL,
  end INTEGER NOT NULL, allowance INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS availability_observations(
  id TEXT PRIMARY KEY, budget TEXT NOT NULL, step TEXT NOT NULL,
  start INTEGER NOT NULL, end INTEGER NOT NULL);
'''
TABLES = ['availability_budgets', 'availability_observations']


def duration(intervals):
    covered = 0
    right = None
    for start, end in sorted(intervals):
        if right is None or start > right:
            covered += end - start
            right = end
        elif end > right:
            covered += end - right
            right = end
    return covered


def handle(db, command):
    op = command['op']
    if op == 'budget':
        if (command['start'] >= command['end'] or command['allowance'] < 0
                or not one(db, 'SELECT id FROM domains WHERE id=?', (command['domain'],))):
            return {'decision': 'invalid_budget'}
        db.execute('INSERT INTO availability_budgets VALUES(?,?,?,?,?)', (
            command['id'], command['domain'], command['start'], command['end'], command['allowance']))
        return {'decision': 'budget_registered'}
    budget = one(db, 'SELECT * FROM availability_budgets WHERE id=?', (command['budget'],))
    if not budget:
        return {'decision': 'unknown_budget'}
    if op == 'observe':
        step = one(db, '''SELECT s.state, p.domain_id FROM action_steps s
            JOIN action_plans p ON p.id=s.plan_id WHERE s.id=?''', (command['step'],))
        start, end = max(command['start'], budget['start']), min(command['end'], budget['end'])
        if not step or step['state'] != 'failed' or step['domain_id'] != budget['domain'] or start >= end:
            return {'decision': 'observation_unsubstantiated'}
        db.execute('INSERT INTO availability_observations VALUES(?,?,?,?,?)', (
            command['id'], budget['id'], command['step'], start, end))
        return {'decision': 'observation_recorded'}
    if op == 'assess':
        events = many(db, '''SELECT start,end FROM availability_observations
            WHERE budget=? ORDER BY start,end''', (budget['id'],))
        unavailable = duration((event['start'], event['end']) for event in events)
        return {'decision': 'within_budget' if unavailable <= budget['allowance'] else 'budget_exhausted',
                'unavailable': unavailable, 'remaining': max(0, budget['allowance'] - unavailable)}
    return {'decision': 'unknown_operation'}


def run(db, command):
    return act(db, 'availability', command, handle)

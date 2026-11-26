"""Local controller rollout telemetry, separated from action dispatch."""
from .store import act, many, one

SCHEMA = '''
CREATE TABLE IF NOT EXISTS experiments(id TEXT PRIMARY KEY, resource TEXT NOT NULL, revision TEXT NOT NULL,
  minimum INTEGER NOT NULL, threshold INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS experiment_exposures(experiment TEXT NOT NULL, cohort TEXT NOT NULL,
  arm TEXT NOT NULL, PRIMARY KEY(experiment,cohort));
CREATE TABLE IF NOT EXISTS experiment_outcomes(experiment TEXT NOT NULL, cohort TEXT NOT NULL,
  failures INTEGER NOT NULL, attempts INTEGER NOT NULL, PRIMARY KEY(experiment,cohort));
'''
TABLES = ['experiments', 'experiment_exposures', 'experiment_outcomes']


def handle(db, cmd):
    op = cmd['op']
    if op == 'open':
        revision = one(db, 'SELECT resource FROM desired_revisions WHERE id=?', (cmd['revision'],))
        if not revision or cmd['minimum'] < 1 or not 0 <= cmd['threshold'] <= 100:
            return {'decision': 'experiment_denied'}
        db.execute('INSERT INTO experiments VALUES(?,?,?,?,?)', (cmd['id'], revision['resource'],
                   cmd['revision'], cmd['minimum'], cmd['threshold']))
        return {'decision': 'experiment_open'}
    trial = one(db, 'SELECT * FROM experiments WHERE id=?', (cmd['experiment'],))
    if not trial:
        return {'decision': 'unknown_experiment'}
    if op == 'expose':
        if cmd['arm'] not in ('control', 'candidate') or one(db, '''SELECT cohort FROM experiment_exposures
            WHERE experiment=? AND cohort=?''', (trial['id'], cmd['cohort'])):
            return {'decision': 'exposure_denied'}
        db.execute('INSERT INTO experiment_exposures VALUES(?,?,?)', (trial['id'], cmd['cohort'], cmd['arm']))
        return {'decision': 'exposed'}
    if op == 'observe':
        key = trial['id'], cmd['cohort']
        if not 0 <= cmd['failures'] <= cmd['attempts'] or not one(db, '''SELECT cohort FROM experiment_exposures
            WHERE experiment=? AND cohort=?''', key) or one(db, '''SELECT cohort FROM experiment_outcomes
            WHERE experiment=? AND cohort=?''', key):
            return {'decision': 'outcome_denied'}
        db.execute('INSERT INTO experiment_outcomes VALUES(?,?,?,?)', (*key, cmd['failures'], cmd['attempts']))
        return {'decision': 'outcome_recorded'}
    if op == 'assess':
        totals = many(db, '''SELECT e.arm, SUM(o.attempts) AS attempts,SUM(o.failures) AS failures
            FROM experiment_exposures e JOIN experiment_outcomes o USING (experiment,cohort)
            WHERE e.experiment=? GROUP BY e.arm ORDER BY e.arm''', (trial['id'],))
        ready = len(totals) == 2 and all(r['attempts'] >= trial['minimum'] for r in totals)
        if not ready:
            return {'decision': 'insufficient_exposure', 'arms': totals}
        passed = all(100*r['failures'] <= trial['threshold']*r['attempts'] for r in totals)
        return {'decision': 'experiment_passed' if passed else 'experiment_paused', 'arms': totals}
    return {'decision': 'unknown_operation'}


def run(db, cmd):
    return act(db, 'experiment', cmd, handle)

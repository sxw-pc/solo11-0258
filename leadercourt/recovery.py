"""Persist logical recovery points and restore their resource revision inventory."""
from .store import act, many, one

SCHEMA = '''
CREATE TABLE IF NOT EXISTS recovery_points(id TEXT PRIMARY KEY, domain TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS recovery_entries(point TEXT NOT NULL, resource TEXT NOT NULL,
   revision TEXT NOT NULL, digest TEXT NOT NULL, PRIMARY KEY(point,resource));
CREATE TABLE IF NOT EXISTS recovery_targets(id TEXT PRIMARY KEY, point TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS recovery_restored(target TEXT NOT NULL, resource TEXT NOT NULL,
   revision TEXT NOT NULL, digest TEXT NOT NULL, PRIMARY KEY(target,resource));
'''
TABLES = ['recovery_points', 'recovery_entries', 'recovery_targets', 'recovery_restored']


def handle(db, cmd):
    op = cmd['op']
    if op == 'capture':
        revisions = many(db, '''SELECT m.resource,r.id AS revision,r.digest FROM domain_members m
            LEFT JOIN desired_revisions r ON r.id=(SELECT id FROM desired_revisions
              WHERE domain_id=m.domain_id AND resource=m.resource ORDER BY generation DESC LIMIT 1)
            WHERE m.domain_id=? ORDER BY m.resource''', (cmd['domain'],))
        if not revisions or any(r['revision'] is None for r in revisions):
            return {'decision': 'unresolved_resources'}
        db.execute('INSERT INTO recovery_points VALUES(?,?)', (cmd['id'], cmd['domain']))
        db.executemany('INSERT INTO recovery_entries VALUES(?,?,?,?)',
            [(cmd['id'], r['resource'],r['revision'],r['digest']) for r in revisions])
        return {'decision': 'recovery_point_captured', 'resources': len(revisions)}
    if op == 'restore':
        entries = many(db, 'SELECT resource,revision,digest FROM recovery_entries WHERE point=? ORDER BY resource',
                       (cmd['point'],))
        if not entries or one(db, 'SELECT id FROM recovery_targets WHERE id=?', (cmd['target'],)):
            return {'decision': 'restore_denied'}
        db.execute('INSERT INTO recovery_targets VALUES(?,?)', (cmd['target'], cmd['point']))
        db.executemany('INSERT INTO recovery_restored VALUES(?,?,?,?)', [(cmd['target'], r['resource'],
                       r['revision'], r['digest']) for r in entries])
        return {'decision': 'target_restored', 'resources': entries}
    return {'decision': 'unknown_operation'}


def run(db, cmd):
    return act(db, 'recovery', cmd, handle)

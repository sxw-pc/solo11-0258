"""Simulate a node-local artifact mirror with byte accounting and active pins."""
from .store import act, many, one

SCHEMA = '''
CREATE TABLE IF NOT EXISTS mirrors(id TEXT PRIMARY KEY, domain TEXT NOT NULL, capacity INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS mirror_layers(
  mirror TEXT NOT NULL, digest TEXT NOT NULL, bytes INTEGER NOT NULL, PRIMARY KEY(mirror,digest));
CREATE TABLE IF NOT EXISTS mirror_pins(
  mirror TEXT NOT NULL, resource TEXT NOT NULL, digest TEXT NOT NULL, PRIMARY KEY(mirror,resource,digest));
'''
TABLES = ['mirrors', 'mirror_layers', 'mirror_pins']


def handle(db, command):
    op = command['op']
    if op == 'node':
        if command['capacity'] < 1 or not one(db, 'SELECT id FROM domains WHERE id=?', (command['domain'],)):
            return {'decision': 'invalid_node'}
        db.execute('INSERT INTO mirrors VALUES(?,?,?)', (command['id'], command['domain'], command['capacity']))
        return {'decision': 'node_registered'}
    mirror = one(db, 'SELECT * FROM mirrors WHERE id=?', (command['node'],))
    if not mirror:
        return {'decision': 'unknown_node'}
    layers = {layer['digest']: layer['bytes'] for layer in many(db,
        'SELECT digest,bytes FROM mirror_layers WHERE mirror=?', (mirror['id'],))}
    if op == 'fetch':
        digest, size = command['digest'], command['bytes']
        if digest in layers:
            return {'decision': 'cache_hit' if layers[digest] == size else 'size_conflict'}
        if size <= 0 or sum(layers.values()) + size > mirror['capacity']:
            return {'decision': 'cache_full'}
        db.execute('INSERT INTO mirror_layers VALUES(?,?,?)', (mirror['id'], digest, size))
        return {'decision': 'layer_fetched', 'transferred': size}
    if op in ('pin', 'unpin'):
        resource, digest = command['resource'], command['digest']
        if digest not in layers or not one(db, 'SELECT 1 FROM domain_members WHERE domain_id=? AND resource=?',
                                           (mirror['domain'], resource)):
            return {'decision': 'pin_denied'}
        identity = mirror['id'], resource, digest
        if op == 'pin':
            db.execute('INSERT OR IGNORE INTO mirror_pins VALUES(?,?,?)', identity)
        else:
            db.execute('DELETE FROM mirror_pins WHERE mirror=? AND resource=? AND digest=?', identity)
        return {'decision': 'pinned' if op == 'pin' else 'unpinned'}
    if op == 'evict':
        digest = command['digest']
        if digest not in layers or one(db, 'SELECT 1 FROM mirror_pins WHERE mirror=? AND digest=?', (mirror['id'], digest)):
            return {'decision': 'eviction_denied'}
        db.execute('DELETE FROM mirror_layers WHERE mirror=? AND digest=?', (mirror['id'], digest))
        return {'decision': 'evicted', 'reclaimed': layers[digest]}
    return {'decision': 'unknown_operation'}


def run(db, command):
    return act(db, 'mirror', command, handle)

"""Select a bounded review packet from recorded controller events."""
from .store import act, many, one

SCHEMA = '''
CREATE TABLE IF NOT EXISTS retention_packets(id TEXT PRIMARY KEY, capacity INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS retention_items(
  packet TEXT NOT NULL, event_id TEXT NOT NULL, size INTEGER NOT NULL,
  PRIMARY KEY(packet,event_id));
'''
TABLES = ['retention_packets', 'retention_items']


def handle(db, command):
    op = command['op']
    if op == 'open':
        if command['capacity'] < 1:
            return {'decision': 'invalid_capacity'}
        db.execute('INSERT INTO retention_packets VALUES(?,?)', (command['id'], command['capacity']))
        return {'decision': 'packet_open'}
    packet = one(db, 'SELECT * FROM retention_packets WHERE id=?', (command['packet'],))
    if not packet:
        return {'decision': 'unknown_packet'}
    if op == 'keep':
        event = one(db, 'SELECT subsystem,payload,result FROM events WHERE event_id=?', (command['event'],))
        if not event or event['subsystem'] == 'retention':
            return {'decision': 'unknown_controller_event'}
        size = sum(len(event[field].encode('utf-8')) for field in ('payload', 'result'))
        items = many(db, 'SELECT event_id,size FROM retention_items WHERE packet=?', (packet['id'],))
        if any(item['event_id'] == command['event'] for item in items):
            return {'decision': 'already_retained'}
        if sum(item['size'] for item in items) + size > packet['capacity']:
            return {'decision': 'packet_full'}
        db.execute('INSERT INTO retention_items VALUES(?,?,?)', (packet['id'], command['event'], size))
        return {'decision': 'event_retained', 'bytes': size}
    if op == 'inspect':
        items = many(db, '''SELECT i.event_id,i.size,e.subsystem FROM retention_items i
            JOIN events e ON e.event_id=i.event_id WHERE i.packet=? ORDER BY e.seq''', (packet['id'],))
        return {'decision': 'packet_ready', 'items': items, 'bytes': sum(item['size'] for item in items)}
    return {'decision': 'unknown_operation'}


def run(db, command):
    return act(db, 'retention', command, handle)

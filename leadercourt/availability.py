"""Availability accounting for a simulated regional control plane.

The legacy interface (``budget`` / ``observe`` / ``assess`` without a
``protocol``) charges the union of failed-step intervals against an outage
allowance.  It cannot distinguish a newly opened probe connection from an
established customer session that cannot be moved between recovery paths.

The session interface keeps those facts apart:

* ``path`` registers a recovery path.  Its identity is ``(domain, name)``; a
  path with the same name in another domain is never a substitute.
* ``batch`` registers an offline batch of already-established sessions with a
  demand window and the only path names its clients may use.  Batches are the
  settlement unit and are allocated in registration order.
* ``probe`` records timed evidence.  ``result=available`` proves the path in
  exactly that interval, nothing outside it.  A probe may instead name an
  action ``step``; its state is then derived from the verified takeover
  receipt for that step and stays ``pending`` until that receipt exists.
* ``reconnect`` records an explicit re-establishment receipt for a batch and
  the time it became effective.
* ``assess`` settles one incident under one signed protocol and stores an
  immutable audit (``audit`` retrieves audits, including ones later marked
  affected by changed evidence).

``client`` protocol: a batch stays pinned to the one path proven by the
earliest successful probe and may not move, even when another allowed path is
proven in a later adjacent interval, until a reconnect receipt is recorded.
``interval`` protocol: each probe request is reconnectable, so adjacent
intervals may be settled independently against success evidence.

Coverage is session volume-time: served sessions times interval duration.
Unavailable volume-time is demand minus coverage (lost sessions, missing
proof, or capacity shortfall).  Remaining budget is the outage allowance less
unavailable time.  Every figure carries the evidence it rests on.
"""
import json
from collections import defaultdict

from .store import act, many, one

SCHEMA = '''
CREATE TABLE IF NOT EXISTS availability_budgets(
  id TEXT PRIMARY KEY, domain TEXT NOT NULL, start INTEGER NOT NULL,
  end INTEGER NOT NULL, allowance INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS availability_observations(
  id TEXT PRIMARY KEY, budget TEXT NOT NULL, step TEXT NOT NULL,
  start INTEGER NOT NULL, end INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS availability_paths(
  id TEXT PRIMARY KEY, domain TEXT NOT NULL, name TEXT NOT NULL,
  capacity INTEGER NOT NULL, UNIQUE(domain, name));
CREATE TABLE IF NOT EXISTS availability_batches(
  id TEXT PRIMARY KEY, budget TEXT NOT NULL, sessions INTEGER NOT NULL,
  start INTEGER NOT NULL, end INTEGER NOT NULL, paths TEXT NOT NULL,
  ordinal INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS availability_evidence(
  id TEXT PRIMARY KEY, budget TEXT NOT NULL, kind TEXT NOT NULL,
  path TEXT, batch TEXT, step TEXT, start INTEGER, end INTEGER,
  result TEXT NOT NULL, state TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS availability_reconnects(
  id TEXT PRIMARY KEY, budget TEXT NOT NULL, batch TEXT NOT NULL,
  at INTEGER NOT NULL, proof TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS availability_marks(
  id TEXT PRIMARY KEY, evidence TEXT NOT NULL, receipt TEXT NOT NULL,
  reason TEXT NOT NULL, at INTEGER, batches TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS availability_assessments(
  id TEXT PRIMARY KEY, budget TEXT NOT NULL, protocol TEXT NOT NULL,
  unavailable INTEGER NOT NULL, remaining INTEGER NOT NULL, audit TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS availability_coverage(
  assessment TEXT NOT NULL, batch TEXT NOT NULL, sessions INTEGER NOT NULL,
  demand INTEGER NOT NULL, voltime INTEGER NOT NULL, covered_sessions INTEGER NOT NULL,
  paths TEXT NOT NULL, evidence TEXT NOT NULL, affected TEXT,
  reasons TEXT NOT NULL, segments TEXT NOT NULL,
  PRIMARY KEY(assessment, batch));
'''
TABLES = [
    'availability_budgets', 'availability_observations', 'availability_paths',
    'availability_batches', 'availability_evidence', 'availability_reconnects',
    'availability_marks', 'availability_assessments', 'availability_coverage',
]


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


def _observed_state(effect):
    return {'applied': 'available', 'failed': 'failed'}.get(effect, 'pending')


def _latest_effect(db, step_id):
    receipt = one(db, '''SELECT effect FROM external_receipts
        WHERE step_id=? AND status='verified' ORDER BY rowid DESC LIMIT 1''', (step_id,))
    return receipt['effect'] if receipt else None


def _evidence_state(db, row):
    """Resolve evidence from the fact it claims, not from a caller's label."""
    if row['kind'] == 'probe':
        return row['state']
    if row['kind'] != 'receipt':
        return 'pending'
    return _observed_state(_latest_effect(db, row['step']))


def _append(value, item):
    parts = [part for part in (value or '').split(',') if part]
    return ','.join(parts if item in parts else parts + [item])


def record_receipt(db, step_id, receipt_id, at=None):
    """Mark settlements that relied on an interval a verified receipt changed.

    Issued assessments keep their original figures.  Their coverage rows gain
    the evidence id as ``affected`` and a mark records the receipt plus the
    session batches that relied on it, so ``audit`` remains answerable.
    """
    receipts = many(db, '''SELECT effect FROM external_receipts
        WHERE step_id=? AND status='verified' ORDER BY rowid DESC''', (step_id,))
    new_state = _observed_state(receipts[0]['effect'] if receipts else None)
    old_state = _observed_state(receipts[1]['effect'] if len(receipts) > 1 else None)
    if new_state == old_state:
        return []
    marked = []
    for evidence in many(db, '''SELECT * FROM availability_evidence
            WHERE kind='receipt' AND step=? ORDER BY id''', (step_id,)):
        citing = [row for row in many(db, '''SELECT * FROM availability_coverage
                WHERE evidence LIKE ? ORDER BY assessment,batch''',
                ('%' + evidence['id'] + '%',))
            if evidence['id'] in row['evidence'].split(',')]
        if not citing:
            continue
        mark_id = 'mark:%s:%s' % (evidence['id'], receipt_id)
        if one(db, 'SELECT 1 FROM availability_marks WHERE id=?', (mark_id,)):
            continue
        batches = [{'assessment': row['assessment'], 'batch': row['batch']}
                   for row in citing]
        for row in citing:
            db.execute('UPDATE availability_coverage SET affected=? WHERE assessment=? AND batch=?',
                       (_append(row['affected'], evidence['id']),
                        row['assessment'], row['batch']))
        db.execute('INSERT INTO availability_marks VALUES(?,?,?,?,?,?)',
                   (mark_id, evidence['id'], receipt_id,
                    'verified_receipt_changed_interval', at,
                    json.dumps(batches, sort_keys=True)))
        marked.append(evidence['id'])
    return marked


def _path(db, budget, name):
    return one(db, 'SELECT * FROM availability_paths WHERE domain=? AND name=?',
               (budget['domain'], name))


def _window(budget, batch):
    start, end = max(batch['start'], budget['start']), min(batch['end'], budget['end'])
    return (start, end) if start < end else None


def _allowed(batch):
    return [name for name in batch['paths'].split(',') if name]


def _clamp(budget, start, end):
    left, right = max(start, budget['start']), min(end, budget['end'])
    return (left, right) if left < right else None


def _pin(candidates, at):
    """Pick the path proven by the earliest successful probe at ``at``."""
    proven = {}
    for row in candidates:
        if row['start'] <= at < row['end'] and row['state'] == 'available':
            proven.setdefault(row['path'], []).append(row)
    if not proven:
        return None
    return min(proven, key=lambda name: (min(row['start'] for row in proven[name]), name))


def _assessment(db, command, budget):
    protocol, audit_id = command['protocol'], command['id']
    if protocol not in ('client', 'interval'):
        return {'decision': 'invalid_protocol'}
    if one(db, 'SELECT 1 FROM availability_assessments WHERE id=?', (audit_id,)):
        return {'decision': 'duplicate_assessment'}

    batches = many(db, 'SELECT * FROM availability_batches WHERE budget=? ORDER BY ordinal,id',
                   (budget['id'],))
    paths = {row['name']: row for row in many(db,
        'SELECT * FROM availability_paths WHERE domain=? ORDER BY name', (budget['domain'],))}
    evidence = []
    for row in many(db, 'SELECT * FROM availability_evidence WHERE budget=? ORDER BY start,id',
                    (budget['id'],)):
        window = _clamp(budget, row['start'], row['end'])
        if window:
            row = dict(row, start=window[0], end=window[1])
            row['state'] = _evidence_state(db, row)
            evidence.append(row)
    reconnects = many(db, '''SELECT * FROM availability_reconnects
        WHERE budget=? ORDER BY at,id''', (budget['id'],)) if protocol == 'client' else []

    windows, allowed = {}, {}
    points = {budget['start'], budget['end']}
    for batch in batches:
        windows[batch['id']] = _window(budget, batch)
        allowed[batch['id']] = _allowed(batch)
        if windows[batch['id']]:
            points.update(windows[batch['id']])
    for row in evidence:
        points.update((row['start'], row['end']))
    for row in reconnects:
        points.add(max(budget['start'], min(budget['end'], row['at'])))
    points = sorted(points)

    def considered(batch):
        window = windows[batch['id']]
        if not window:
            return []
        names = set(allowed[batch['id']])
        return [row for row in evidence if row['path'] in names
                and (not row['batch'] or row['batch'] == batch['id'])
                and row['start'] < window[1] and row['end'] > window[0]]

    reconnect_at = defaultdict(list)
    for row in reconnects:
        reconnect_at[row['batch']].append(row)

    summary = {batch['id']: {
        'sessions': batch['sessions'], 'demand': 0, 'voltime': 0,
        'paths': set(), 'evidence': set(row['id'] for row in considered(batch)),
        'reasons': set(), 'segments': []} for batch in batches}
    pinned = {batch['id']: None for batch in batches}
    released = {batch['id']: set() for batch in batches}

    for left, right in zip(points, points[1:]):
        if right <= left:
            continue
        candidates, active = {}, {}
        for batch in batches:
            bid = batch['id']
            window = windows[bid]
            in_window = bool(window) and left >= window[0] and right <= window[1]
            active[bid] = sorted({row['path'] for row in considered(batch)
                                  if row['state'] == 'available'
                                  and row['start'] <= left < row['end']}) if in_window else []
            if protocol == 'client':
                for row in reconnect_at[bid]:
                    if row['id'] not in released[bid] and row['at'] <= left:
                        released[bid].add(row['id'])
                        pinned[bid] = None
                if in_window and pinned[bid] is None:
                    pinned[bid] = _pin(considered(batch), left)
                candidates[bid] = [pinned[bid]] if pinned[bid] in active[bid] else []
            else:
                candidates[bid] = active[bid]

        served = {batch['id']: 0 for batch in batches}
        carried = defaultdict(int)
        for batch in batches:
            bid, remaining = batch['id'], batch['sessions']
            for name in candidates[bid]:
                room = paths[name]['capacity'] - carried[name]
                take = min(remaining, max(0, room))
                if take:
                    served[bid] += take
                    carried[name] += take
                    remaining -= take
                if not remaining:
                    break

        for batch in batches:
            bid = batch['id']
            window = windows[bid]
            if not window or left < window[0] or right > window[1]:
                continue
            sessions, got, available = batch['sessions'], served[bid], active[bid]
            if got >= sessions:
                reason = 'served'
            elif not available:
                reason = 'unproven_path'
            elif protocol == 'client' and pinned[bid] not in available:
                reason = 'no_reconnect_receipt'
            else:
                reason = 'capacity_short'
            segment = {
                'start': left, 'end': right, 'sessions': sessions, 'served': got,
                'paths': list(candidates[bid]) if got > 0 else [],
                'evidence': sorted(row['id'] for row in considered(batch)
                                   if row['start'] < right and row['end'] > left),
                'reason': reason}
            item = summary[bid]
            item['segments'].append(segment)
            item['demand'] += sessions * (right - left)
            item['voltime'] += got * (right - left)
            item['paths'].update(segment['paths'])
            if reason != 'served':
                item['reasons'].add(reason)

    total_demand = sum(item['demand'] for item in summary.values())
    total_covered = sum(item['voltime'] for item in summary.values())
    unavailable = total_demand - total_covered
    remaining = max(0, budget['allowance'] - unavailable)
    result = {
        'decision': 'within_budget' if unavailable <= budget['allowance'] else 'budget_exhausted',
        'protocol': protocol, 'audit': audit_id, 'demand': total_demand,
        'covered': total_covered, 'unavailable': unavailable, 'remaining': remaining,
        'batches': []}
    for batch in batches:
        bid, item = batch['id'], summary[batch['id']]
        reasons = sorted(item['reasons']) or (
            ['outside_budget'] if not windows[bid] else ['served'])
        record = {
            'batch': bid, 'sessions': item['sessions'],
            'demand': item['demand'], 'voltime': item['voltime'],
            'unavailable': item['demand'] - item['voltime'],
            'paths': sorted(item['paths']), 'evidence': sorted(item['evidence']),
            'reasons': reasons, 'segments': item['segments']}
        result['batches'].append(record)
        served = max((segment['served'] for segment in item['segments']), default=0)
        db.execute('''INSERT INTO availability_coverage VALUES(?,?,?,?,?,?,?,?,?,?,?)''', (
            audit_id, bid, item['sessions'], item['demand'], item['voltime'],
            served, ','.join(record['paths']), ','.join(record['evidence']),
            None, ','.join(reasons), json.dumps(item['segments'], sort_keys=True)))
    db.execute('INSERT INTO availability_assessments VALUES(?,?,?,?,?,?)', (
        audit_id, budget['id'], protocol, unavailable, remaining,
        json.dumps(result, sort_keys=True)))
    return result


def _audit(db, command):
    stored = one(db, 'SELECT * FROM availability_assessments WHERE id=?', (command['id'],))
    if not stored:
        return {'decision': 'unknown_audit'}
    coverage = many(db, 'SELECT * FROM availability_coverage WHERE assessment=? ORDER BY batch',
                    (stored['id'],))
    cited = {part for row in coverage for part in row['evidence'].split(',') if part}
    marks = []
    for row in many(db, 'SELECT * FROM availability_marks ORDER BY id'):
        referred = json.loads(row['batches'])
        if row['evidence'] in cited and any(
                item['assessment'] == stored['id'] for item in referred):
            marks.append({'evidence': row['evidence'], 'receipt': row['receipt'],
                          'reason': row['reason'], 'at': row['at'],
                          'batches': referred})
    affected = [{'batch': row['batch'], 'evidence': evidence}
                for row in coverage for evidence in (row['affected'] or '').split(',')
                if evidence]
    return {'decision': 'audit_available', 'id': stored['id'], 'budget': stored['budget'],
            'protocol': stored['protocol'], 'unavailable': stored['unavailable'],
            'remaining': stored['remaining'], 'result': json.loads(stored['audit']),
            'coverage': coverage, 'affected': affected, 'marks': marks}


def handle(db, command):
    op = command['op']
    if op == 'budget':
        if (command['start'] >= command['end'] or command['allowance'] < 0
                or not one(db, 'SELECT id FROM domains WHERE id=?', (command['domain'],))
                or one(db, 'SELECT 1 FROM availability_budgets WHERE id=?', (command['id'],))):
            return {'decision': 'invalid_budget'}
        db.execute('INSERT INTO availability_budgets VALUES(?,?,?,?,?)', (
            command['id'], command['domain'], command['start'], command['end'],
            command['allowance']))
        return {'decision': 'budget_registered'}
    if op == 'path':
        if (not one(db, 'SELECT id FROM domains WHERE id=?', (command['domain'],))
                or not command['name'] or command['capacity'] < 1
                or one(db, 'SELECT 1 FROM availability_paths WHERE id=?', (command['id'],))
                or one(db, 'SELECT 1 FROM availability_paths WHERE domain=? AND name=?',
                       (command['domain'], command['name']))):
            return {'decision': 'invalid_path'}
        db.execute('INSERT INTO availability_paths VALUES(?,?,?,?)', (
            command['id'], command['domain'], command['name'], command['capacity']))
        return {'decision': 'path_registered'}
    if op == 'audit':
        return _audit(db, command)
    budget = one(db, 'SELECT * FROM availability_budgets WHERE id=?', (command['budget'],)) \
        if command.get('budget') else None
    if not budget:
        return {'decision': 'unknown_budget'}
    if op == 'batch':
        names = command.get('paths') or []
        if (command['sessions'] < 1 or command['start'] >= command['end'] or not names
                or len(set(names)) != len(names)
                or any(not _path(db, budget, name) for name in names)
                or one(db, 'SELECT 1 FROM availability_batches WHERE id=?', (command['id'],))):
            return {'decision': 'invalid_batch'}
        ordinal = one(db, '''SELECT COALESCE(MAX(ordinal),0)+1 next
            FROM availability_batches WHERE budget=?''', (budget['id'],))['next']
        db.execute('INSERT INTO availability_batches VALUES(?,?,?,?,?,?,?)', (
            command['id'], budget['id'], command['sessions'], command['start'],
            command['end'], ','.join(names), ordinal))
        return {'decision': 'batch_registered'}
    if op == 'probe':
        if one(db, 'SELECT 1 FROM availability_evidence WHERE id=?', (command['id'],)):
            return {'decision': 'duplicate_evidence'}
        window = _clamp(budget, command['start'], command['end'])
        if not window or not _path(db, budget, command['path']):
            return {'decision': 'evidence_unsubstantiated'}
        step = command.get('step')
        if step:
            action = one(db, '''SELECT s.state, p.domain_id FROM action_steps s
                JOIN action_plans p ON p.id=s.plan_id WHERE s.id=?''', (step,))
            if not action or action['domain_id'] != budget['domain']:
                return {'decision': 'evidence_unsubstantiated'}
            kind, result = 'receipt', 'receipt'
        else:
            if command.get('result') not in ('available', 'failed'):
                return {'decision': 'evidence_unsubstantiated'}
            kind, result = 'probe', command['result']
        if command.get('batch') and not one(db, '''SELECT 1 FROM availability_batches
                WHERE id=? AND budget=?''', (command['batch'], budget['id'])):
            return {'decision': 'evidence_unsubstantiated'}
        db.execute('INSERT INTO availability_evidence VALUES(?,?,?,?,?,?,?,?,?,?)', (
            command['id'], budget['id'], kind, command['path'], command.get('batch'),
            step, window[0], window[1], result, 'pending' if step else result))
        return {'decision': 'evidence_recorded'}
    if op == 'reconnect':
        if (not one(db, 'SELECT 1 FROM availability_batches WHERE id=? AND budget=?',
                    (command['batch'], budget['id']))
                or not command.get('proof')
                or one(db, 'SELECT 1 FROM availability_reconnects WHERE id=?', (command['id'],))):
            return {'decision': 'reconnect_unsubstantiated'}
        db.execute('INSERT INTO availability_reconnects VALUES(?,?,?,?,?)', (
            command['id'], budget['id'], command['batch'], command['at'], command['proof']))
        return {'decision': 'reconnect_recorded'}
    if op == 'assess':
        if command.get('protocol'):
            return _assessment(db, command, budget)
        events = many(db, '''SELECT start,end FROM availability_observations
            WHERE budget=? ORDER BY start,end''', (budget['id'],))
        unavailable = duration((event['start'], event['end']) for event in events)
        return {'decision': 'within_budget' if unavailable <= budget['allowance']
                else 'budget_exhausted', 'unavailable': unavailable,
                'remaining': max(0, budget['allowance'] - unavailable)}
    if op == 'observe':
        step = one(db, '''SELECT s.state, p.domain_id FROM action_steps s
            JOIN action_plans p ON p.id=s.plan_id WHERE s.id=?''', (command['step'],))
        start, end = max(command['start'], budget['start']), min(command['end'], budget['end'])
        if (not step or step['state'] != 'failed' or step['domain_id'] != budget['domain']
                or start >= end):
            return {'decision': 'observation_unsubstantiated'}
        db.execute('INSERT INTO availability_observations VALUES(?,?,?,?,?)', (
            command['id'], budget['id'], command['step'], start, end))
        return {'decision': 'observation_recorded'}
    return {'decision': 'unknown_operation'}


def run(db, command):
    return act(db, 'availability', command, handle)

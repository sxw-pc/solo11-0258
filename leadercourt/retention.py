"""Build and independently re-check bounded controller review packets.

A packet is the only artifact an off-site reviewer holds, so every review
record must let the reviewer re-derive, from packet content alone, both the
recorded decision and the business basis of the first decisive controller
check.  Two approval modes exist:

* ``empty``    - the packet may carry verbatim original events only;
* ``handoff``  - the packet may additionally carry signed handoff facts with
                 a source, a point in time and explicit coverage scopes.

Original events are never rewritten: they are retained verbatim and charged
for once even when several reviews share them.  Handoff facts can only prove
absence inside their declared coverage.  A truncated raw log that merely
replays the same denial is never treated as proof: when the basis cannot be
sourced the review is recorded as ``evidence_missing`` with the concrete
gaps named explicitly.
"""
import json

from .store import act, connect, many, one

SCHEMA = '''
CREATE TABLE IF NOT EXISTS retention_packets(
  id TEXT PRIMARY KEY, capacity INTEGER NOT NULL, mode TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS retention_items(
  packet TEXT NOT NULL, event_id TEXT NOT NULL, seq INTEGER NOT NULL,
  size INTEGER NOT NULL, PRIMARY KEY(packet,event_id));
CREATE TABLE IF NOT EXISTS retention_handoffs(
  packet TEXT NOT NULL, handoff_id TEXT NOT NULL, at_ts INTEGER NOT NULL,
  source TEXT NOT NULL, covers TEXT NOT NULL, size INTEGER NOT NULL,
  PRIMARY KEY(packet,handoff_id));
CREATE TABLE IF NOT EXISTS retention_reviews(
  packet TEXT NOT NULL, target_event TEXT NOT NULL, priority INTEGER NOT NULL,
  decision TEXT, basis_code TEXT, verdict TEXT NOT NULL,
  evidence TEXT NOT NULL, missing TEXT NOT NULL, size INTEGER NOT NULL,
  PRIMARY KEY(packet,target_event));
'''
TABLES = ['retention_packets', 'retention_items', 'retention_handoffs',
          'retention_reviews']

# Tables reconstructed while replaying a packet and the primary-key columns
# used to track which packet record sourced each row.
_TRACE_TABLES = {
    'domains': ('id',), 'domain_members': ('domain_id', 'resource'),
    'leadership_terms': ('domain_id', 'term'),
    'fence_tokens': ('domain_id', 'term'), 'heartbeats': ('id',),
    'desired_revisions': ('id',), 'action_plans': ('id',),
    'action_steps': ('id',), 'external_receipts': ('id',),
}
EMPTY, HANDOFF = 'empty', 'handoff'


def _canonical(obj):
    return json.dumps(obj, ensure_ascii=False, sort_keys=True,
                      separators=(',', ':')).encode('utf-8')


def _event_bytes(event):
    return len(event['payload'].encode('utf-8')) + len(event['result'].encode('utf-8'))


def _handoff_bytes(fact):
    # Bytes of the committed handoff content: fact id, source, point in time
    # and the canonical coverage document.
    covers = _canonical(fact['covers'])
    return (len(fact['id'].encode('utf-8')) + len(fact['source'].encode('utf-8'))
            + len(str(fact['at']).encode('utf-8')) + len(covers))


def _review_bytes(evidence, missing):
    # Bytes of the committed review columns.
    return len(_canonical(evidence)) + len(_canonical(missing))


def _gap_summary(missing):
    """Compact, fixed-shape descriptor of the concrete certification gaps."""
    summary = []
    for gap in missing:
        item = {'need': gap.get('need'), 'reason': gap.get('reason')}
        if 'step' in gap:
            item['step'] = gap['step']
        if 'events' in gap:
            item['events'] = gap['events']
        if 'missing_events' in gap:
            item['missing_events'] = gap['missing_events']
        summary.append(item)
    return summary


def _scope_key(scope):
    return scope['kind'], scope.get('plan'), scope.get('step')


# ---------------------------------------------------------------------------
# Isolated replay with row-level provenance
# ---------------------------------------------------------------------------

def _snapshot(db):
    shot = {}
    for table in _TRACE_TABLES:
        shot[table] = {tuple(row[col] for col in _TRACE_TABLES[table]): dict(row)
                       for row in db.execute('SELECT * FROM ' + table)}
    return shot


def _replay(rows, max_seq=None):
    """Replay verbatim event rows in original seq order in an isolated db.

    Rows after ``max_seq`` are excluded: a late receipt only affects checks
    that run once it is in the log, never an earlier review point.

    Returns the db and a provenance map ``(table, key) -> [ref, ...]`` where
    every ref is either ``{'type':'event','event_id':...}`` or a handoff ref.
    """
    from . import availability, lease, mirror, plan, takeover
    db = connect(':memory:')
    handlers = {'lease': lease.run, 'plan': plan.run, 'takeover': takeover.run,
                'availability': availability.run, 'mirror': mirror.run}
    provenance = {}
    ordered = sorted(rows, key=lambda r: r['seq'])
    for row in ordered:
        if max_seq is not None and row['seq'] > max_seq:
            break
        before = _snapshot(db)
        handlers[row['subsystem']](db, json.loads(row['payload']))
        after = _snapshot(db)
        ref = {'type': 'event', 'event_id': row['event_id']}
        for table, rows_after in after.items():
            for key, current in rows_after.items():
                if key not in before[table] or before[table][key] != current:
                    provenance.setdefault((table, key), []).append(ref)
    return db, provenance


def _apply_handoffs(db, provenance, handoffs, target_at):
    """Materialise handoff facts applicable at ``target_at``.

    Returns ``(coverage, conflicts)`` where coverage maps a step scope key to
    the handoff ref and its ``present`` flag.  Facts later than the target
    point in time cannot speak to it and are ignored.
    """
    coverage, conflicts = {}, []
    for h in sorted(handoffs, key=lambda r: r['at_ts']):
        if h['at_ts'] > target_at:
            continue
        ref = {'type': 'handoff', 'handoff_id': h['handoff_id']}
        for scope in json.loads(h['covers']):
            kind = scope['kind']
            if kind == 'action_step':
                key = ('action_steps', (scope['step'],))
                coverage[_scope_key(scope)] = (ref, scope.get('present', True))
                existing = one(db, 'SELECT * FROM action_steps WHERE id=?', (scope['step'],))
                if scope.get('present', True):
                    if existing is None:
                        # The handoff certifies the step exists as part of its
                        # plan and had not completed at the review point.  Its
                        # dependency edge is carried in the scope when known.
                        db.execute('INSERT INTO action_steps VALUES(?,?,?,?,?,?)', (
                            scope['step'], scope.get('plan'), '',
                            scope.get('depends'), 'planned', None))
                        provenance.setdefault(key, []).append(ref)
                    elif existing['state'] == 'confirmed':
                        conflicts.append({'conflict': 'handoff_contradicts_confirmation',
                                          'scope': scope, 'handoff_id': h['handoff_id']})
                    else:
                        provenance.setdefault(key, []).append(ref)
                elif existing is not None:
                    conflicts.append({'conflict': 'handoff_denies_existing_step',
                                      'scope': scope, 'handoff_id': h['handoff_id']})
            elif kind in ('leadership_term', 'desired_revision'):
                coverage[_scope_key(scope)] = (ref, scope.get('present', True))
    return coverage, conflicts


def _refs_for(provenance, table, key):
    return [dict(ref) for ref in provenance.get((table, key), ())]


def _gap(need, **detail):
    detail['need'] = need
    return detail


# ---------------------------------------------------------------------------
# Re-evaluation of plan.dispatch against reconstructed state
# ---------------------------------------------------------------------------

def _evaluate(rows, handoffs, target):
    """Re-run the exact dispatch checks against packet-sourced content.

    Returns a dict with the derived decision, the fine-grained basis code of
    the first decisive check, the evidence refs supporting the whole check
    path and any gaps that prevent independent certification.
    """
    payload = json.loads(target['payload'])
    recorded = json.loads(target['result'])
    db, provenance = _replay(rows, target['seq'])
    coverage, conflicts = _apply_handoffs(db, provenance, handoffs, payload['at'])
    evidence, gaps = [], []

    def touch(refs):
        for ref in refs:
            if ref not in evidence:
                evidence.append(ref)

    step = one(db, 'SELECT * FROM action_steps WHERE id=?', (payload['step'],))
    if step is None:
        gaps.append(_gap('action_step', step=payload['step'],
                         reason='target_step_unknown'))
        return _verdict(recorded, None, 'step_unknown', evidence, gaps, conflicts)
    touch(_refs_for(provenance, 'action_steps', (step['id'],)))
    plan_row = one(db, 'SELECT * FROM action_plans WHERE id=?', (step['plan_id'],))
    if plan_row is None:
        gaps.append(_gap('action_plan', plan=step['plan_id'], reason='plan_unknown'))
        return _verdict(recorded, 'dispatch_denied', 'plan_unknown', evidence, gaps, conflicts)
    touch(_refs_for(provenance, 'action_plans', (plan_row['id'],)))

    if plan_row['state'] not in ('planned', 'partial') or step['state'] != 'planned':
        basis = ('plan_not_open' if plan_row['state'] not in ('planned', 'partial')
                 else 'step_not_planned')
        return _verdict(recorded, 'dispatch_denied', basis, evidence, gaps, conflicts)

    term = one(db, ("SELECT * FROM leadership_terms WHERE domain_id=? AND state='active' "
                    "AND until_ts>=? ORDER BY term DESC LIMIT 1"),
               (plan_row['domain_id'], payload['at']))
    if term is None:
        scope = {'kind': 'leadership_term', 'domain': plan_row['domain_id'],
                 'term': plan_row['term']}
        covered = coverage.get(_scope_key(scope))
        if covered:
            evidence.append(covered[0])
            return _verdict(recorded, 'fenced_dispatch', 'no_active_term',
                            evidence, gaps, conflicts)
        gaps.append(_gap('leadership_term', domain=plan_row['domain_id'],
                         reason='no_active_term', scope=scope))
        return _verdict(recorded, 'fenced_dispatch', 'no_active_term',
                        evidence, gaps, conflicts)
    touch(_refs_for(provenance, 'leadership_terms', (term['domain_id'], term['term'])))
    if term['term'] != plan_row['term'] or term['holder'] != payload['holder']:
        basis = 'term_mismatch' if term['term'] != plan_row['term'] else 'holder_mismatch'
        return _verdict(recorded, 'fenced_dispatch', basis, evidence, gaps, conflicts)

    fence = one(db, ("SELECT * FROM fence_tokens WHERE domain_id=? AND term=? "
                     "AND state='active'"), (plan_row['domain_id'], plan_row['term']))
    if fence is None or fence['holder'] != payload['holder']:
        gaps.append(_gap('fence_token', domain=plan_row['domain_id'],
                         term=plan_row['term'], reason='fence_inactive'))
        return _verdict(recorded, 'fence_token_invalid', 'fence_inactive',
                        evidence, gaps, conflicts)
    touch(_refs_for(provenance, 'fence_tokens', (fence['domain_id'], fence['term'])))

    rev = one(db, 'SELECT * FROM desired_revisions WHERE id=?', (plan_row['revision_id'],))
    if rev is None:
        gaps.append(_gap('desired_revision', revision=plan_row['revision_id'],
                         reason='revision_unknown'))
        return _verdict(recorded, 'goal_changed', 'revision_unknown',
                        evidence, gaps, conflicts)
    touch(_refs_for(provenance, 'desired_revisions', (rev['id'],)))
    latest = one(db, 'SELECT MAX(generation) gen FROM desired_revisions WHERE domain_id=? AND resource=?',
                 (rev['domain_id'], rev['resource']))
    if latest['gen'] != rev['generation']:
        return _verdict(recorded, 'goal_changed', 'generation_superseded',
                        evidence, gaps, conflicts)

    if step['depends']:
        prev = one(db, 'SELECT * FROM action_steps WHERE id=?', (step['depends'],))
        scope = {'kind': 'action_step', 'plan': plan_row['id'], 'step': step['depends']}
        covered = coverage.get(_scope_key(scope))
        # An explicit handoff scope is authoritative within its coverage:
        # present=false certifies the predecessor genuinely does not exist.
        if covered and not covered[1]:
            if prev is not None:
                return _verdict(recorded, 'predecessor_unconfirmed',
                                'predecessor_absent', evidence, gaps,
                                [{'conflict': 'handoff_denies_existing_step',
                                  'scope': scope}])
            if covered[0] not in evidence:
                evidence.append(covered[0])
            return _verdict(recorded, 'predecessor_unconfirmed',
                            'predecessor_absent', evidence, gaps, conflicts)
        if prev is None:
            gaps.append(_gap('action_step', plan=plan_row['id'],
                             step=step['depends'], reason='predecessor_unknown',
                             scope=scope))
            return _verdict(recorded, 'predecessor_unconfirmed',
                            'predecessor_absent', evidence, gaps, conflicts)
        touch(_refs_for(provenance, 'action_steps', (prev['id'],)))
        if prev['state'] != 'confirmed':
            # A failed receipt is a terminal positive fact: no state ever
            # leaves 'failed', so raw events alone prove the non-confirmation.
            terminal_failure = prev['state'] == 'failed'
            if not terminal_failure and not covered:
                gaps.append(_gap('action_step', plan=plan_row['id'],
                                 step=prev['id'], reason='confirmation_absence_unproven',
                                 scope=scope))
            elif covered and covered[0] not in evidence:
                evidence.append(covered[0])
            return _verdict(recorded, 'predecessor_unconfirmed',
                            'predecessor_not_confirmed', evidence, gaps, conflicts)

    return _verdict(recorded, 'dispatched', 'all_checks_passed',
                    evidence, gaps, conflicts)


def _verdict(recorded, decision, basis, evidence, gaps, conflicts):
    if conflicts:
        return {'decision': decision, 'basis_code': basis, 'verdict': 'evidence_conflict',
                'recorded_decision': recorded['decision'], 'evidence': evidence,
                'gaps': gaps + conflicts}
    if gaps:
        return {'decision': decision, 'basis_code': basis, 'verdict': 'evidence_missing',
                'recorded_decision': recorded['decision'], 'evidence': evidence,
                'gaps': gaps}
    if decision is not None and decision != recorded['decision']:
        return {'decision': decision, 'basis_code': basis, 'verdict': 'replay_conflict',
                'recorded_decision': recorded['decision'], 'evidence': evidence,
                'gaps': [{'need': 'decision', 'reason': 'replay_differs_from_record',
                          'derived': decision, 'recorded': recorded['decision']}]}
    return {'decision': recorded['decision'], 'basis_code': basis,
            'verdict': 'verified', 'recorded_decision': recorded['decision'],
            'evidence': evidence, 'gaps': []}


# ---------------------------------------------------------------------------
# Build-side closure planning against the complete source log
# ---------------------------------------------------------------------------

def _load_target(db, event_id):
    target = one(db, ("SELECT seq,event_id,subsystem,payload,result FROM events "
                      "WHERE event_id=?"), (event_id,))
    if not target or target['subsystem'] != 'plan':
        return None
    if json.loads(target['payload']).get('op') != 'dispatch':
        return None
    return target


def _events_naming(pool, entity):
    """All pool events whose payload references ``entity`` by an id field."""
    fields = ('id', 'domain', 'resource', 'revision', 'plan', 'step',
              'depends', 'holder')
    matches = []
    for row in pool:
        body = json.loads(row['payload'])
        if any(body.get(field) == entity for field in fields):
            matches.append(row)
    return matches


def _prerequisites(body):
    """Entity ids an event needs before it can replay successfully."""
    op = body.get('op')
    needed = []
    if op == 'step':
        needed += [body.get('plan'), body.get('depends')]
    elif op == 'plan':
        needed += [body.get('revision'), body.get('domain')]
    elif op == 'dispatch':
        needed += [body.get('step')]
    elif op in ('elect', 'heartbeat', 'fence'):
        needed += [body.get('domain')]
    elif op == 'desired':
        needed += [body.get('domain')]
    return [item for item in needed if item]


def _scope_state(handoffs, plan_id, step_id):
    """Return the present flag of a handoff scope covering this step, else None."""
    for h in handoffs:
        for scope in json.loads(h['covers']):
            if (scope.get('kind') == 'action_step'
                    and scope.get('step') == step_id
                    and (plan_id is None or scope.get('plan') == plan_id)):
                return scope.get('present', True)
    return None


def _closure(db, handoffs, target):
    """Smallest event set (plus scopes) that certifies ``target``.

    Events are pulled by the exact entity id an open gap asks about; every
    pulled event also enqueues its own replay prerequisites (parent plan,
    revision, predecessor step, domain).  Sibling steps the target never
    depends on are never pulled.  A gap no source event can close is a
    completeness claim that only a handoff scope can satisfy.
    """
    tseq = target['seq']
    pool = many(db, ("SELECT seq,event_id,subsystem,payload,result FROM events "
                     "WHERE subsystem != 'retention' AND seq<=? ORDER BY seq"), (tseq,))
    by_id = {row['event_id']: row for row in pool}
    kept = {target['event_id']}
    pending = list(_prerequisites(json.loads(target['payload'])))
    seen = set(pending)
    scopes = {_scope_key(scope) for h in handoffs for scope in json.loads(h['covers'])}
    for _ in range(len(pool) + 1):
        rows = [by_id[e] for e in kept]
        outcome = _evaluate(rows, handoffs, target)
        if outcome['verdict'] != 'evidence_missing' and not pending:
            break
        chosen = None
        if pending:
            entity = pending.pop(0)
            # A present=false handoff already certifies this step's absence;
            # pulling its raw creation event would manufacture a contradiction.
            if _scope_state(handoffs, None, entity) is not False:
                candidates = [row for row in _events_naming(pool, entity)
                              if row['event_id'] not in kept]
                if candidates:
                    chosen = candidates[0]
        if chosen is None and outcome['verdict'] == 'evidence_missing':
            for gap in outcome['gaps']:
                entity = (gap.get('step') or gap.get('plan') or gap.get('revision')
                          or gap.get('domain'))
                if not entity:
                    continue
                if _scope_state(handoffs, gap.get('plan'), entity) is False:
                    continue
                candidates = [row for row in _events_naming(pool, entity)
                              if row['event_id'] not in kept]
                if candidates:
                    chosen = candidates[0]
                    break
        if chosen is None:
            break
        kept.add(chosen['event_id'])
        body = json.loads(chosen['payload'])
        for prereq in _prerequisites(body):
            if (prereq not in seen
                    and _scope_state(handoffs, body.get('plan'), prereq) is not False):
                seen.add(prereq)
                pending.append(prereq)
        # A plan/dispatch also needs the live leadership term; pull the
        # domain's election chain once the domain is being reconstructed.
        if body.get('op') in ('plan', 'elect', 'heartbeat', 'fence') and body.get('domain'):
            for row in _events_naming(pool, body['domain']):
                if row['event_id'] not in kept and json.loads(row['payload']).get('op') == 'elect':
                    kept.add(row['event_id'])
    outcome = _evaluate([by_id[e] for e in kept], handoffs, target)
    missing = []
    for gap in outcome['gaps']:
        if 'scope' in gap and _scope_key(gap['scope']) in scopes:
            continue
        candidates = [row['event_id'] for row in _events_naming(pool, gap['step'])
                      if row['event_id'] not in kept] if gap.get('step') else []
        missing.append(dict(gap, events=candidates))
    return sorted(kept, key=lambda e: by_id[e]['seq']), missing, outcome


# ---------------------------------------------------------------------------
# Packet commands
# ---------------------------------------------------------------------------

def _packet_bytes(db, packet_id):
    items = one(db, 'SELECT COALESCE(SUM(size),0) n FROM retention_items WHERE packet=?',
                (packet_id,))['n']
    handoffs = one(db, 'SELECT COALESCE(SUM(size),0) n FROM retention_handoffs WHERE packet=?',
                   (packet_id,))['n']
    reviews = one(db, 'SELECT COALESCE(SUM(size),0) n FROM retention_reviews WHERE packet=?',
                  (packet_id,))['n']
    return items + handoffs + reviews


def _review_record(target_event, priority, outcome):
    return {
        'target_event': target_event, 'priority': priority,
        'decision': outcome['decision'], 'basis_code': outcome['basis_code'],
        'verdict': outcome['verdict'], 'evidence': outcome['evidence'],
        'missing': outcome['gaps'],
    }


def _plan_reviews(db, packet, targets):
    """Greedy priority selection over the shared evidence union."""
    registered = many(db, 'SELECT * FROM retention_handoffs WHERE packet=?', (packet['id'],))
    planned, used_events = [], set()
    for target_event, priority in sorted(targets, key=lambda t: t[1]):
        target = _load_target(db, target_event)
        if target is None:
            record = {'target_event': target_event, 'priority': priority,
                      'decision': None, 'basis_code': None,
                      'verdict': 'unknown_target', 'evidence': [],
                      'missing': [{'need': 'event', 'reason': 'not_a_dispatch_event'}]}
            record_bytes = _review_bytes(record['evidence'], record['missing'])
            if _packet_bytes(db, packet['id']) + record_bytes > packet['capacity']:
                return {'decision': 'packet_full', 'blocked': target_event}
            _persist_review(db, packet['id'], priority, record, record_bytes)
            planned.append(record)
            continue
        event_ids, missing, outcome = _closure(db, registered, target)
        record = _review_record(target_event, priority, outcome)
        if outcome['verdict'] == 'verified':
            record['missing'] = []
        else:
            record['missing'] = missing
        record_bytes = _review_bytes(record['evidence'], record['missing'])
        # The target dispatch itself is always part of the submitted packet.
        marginal_events = [e for e in event_ids if e not in used_events]
        marginal = sum(_event_bytes(one(db,
            'SELECT payload,result FROM events WHERE event_id=?', (e,)))
            for e in marginal_events)
        if _packet_bytes(db, packet['id']) + marginal + record_bytes > packet['capacity']:
            # The complete proof cannot fit.  Record the target as
            # evidence_missing and name the concrete gap; never certify it.
            record['verdict'] = 'evidence_missing'
            target_size = _event_bytes(target) if target_event not in used_events else 0
            base_missing = _gap_summary(missing)
            rich_missing = _gap_summary(missing + [{'need': 'capacity',
                'reason': 'proof_exceeds_packet_capacity',
                'required_bytes': marginal + record_bytes,
                'missing_events': marginal_events}])
            options = [(rich_missing, _review_bytes(record['evidence'], rich_missing)),
                       (base_missing, _review_bytes(record['evidence'], base_missing))]
            chosen = next((opt for opt in options
                           if _packet_bytes(db, packet['id']) + target_size + opt[1]
                           <= packet['capacity']), None)
            if chosen is None:
                return {'decision': 'packet_full', 'blocked': target_event}
            record['missing'], record_bytes = chosen
            marginal_events = [target_event] if target_event not in used_events else []
            marginal = target_size
        if record['verdict'] == 'verified':
            retain_events = marginal_events
        else:
            retain_events = [e for e in marginal_events if e == target_event]
        for event_id in retain_events:
            row = one(db, 'SELECT seq,payload,result FROM events WHERE event_id=?',
                      (event_id,))
            db.execute('INSERT OR IGNORE INTO retention_items VALUES(?,?,?,?)', (
                packet['id'], event_id, row['seq'], _event_bytes(row)))
            used_events.add(event_id)
        _persist_review(db, packet['id'], priority, record, record_bytes)
        planned.append(record)
    return {'decision': 'reviews_planned', 'reviews': planned,
            'bytes': _packet_bytes(db, packet['id'])}


def _persist_review(db, packet_id, priority, record, record_bytes):
    db.execute('INSERT OR REPLACE INTO retention_reviews VALUES(?,?,?,?,?,?,?,?,?)', (
        packet_id, record['target_event'], priority, record['decision'],
        record['basis_code'], record['verdict'],
        json.dumps(record['evidence'], ensure_ascii=False, sort_keys=True),
        json.dumps(record['missing'], ensure_ascii=False, sort_keys=True),
        record_bytes))


def _verify_packet(db, packet_id):
    """Off-site review: re-derive every verdict from packet records alone."""
    rows = many(db, '''SELECT i.seq,i.event_id,e.subsystem,e.payload,e.result
        FROM retention_items i JOIN events e ON e.event_id=i.event_id
        WHERE i.packet=? ORDER BY i.seq''', (packet_id,))
    handoffs = many(db, 'SELECT * FROM retention_handoffs WHERE packet=?', (packet_id,))
    stored = many(db, 'SELECT * FROM retention_reviews WHERE packet=? ORDER BY priority,target_event',
                  (packet_id,))
    results = []
    for review in stored:
        target = next((r for r in rows if r['event_id'] == review['target_event']), None)
        if target is None:
            results.append({'target_event': review['target_event'],
                            'consistent': False,
                            'problem': 'target_event_not_retained'})
            continue
        derived = _evaluate(rows, handoffs, target)
        verified_match = (derived['verdict'] == 'verified'
                          and review['verdict'] == 'verified'
                          and derived['decision'] == review['decision']
                          and derived['basis_code'] == review['basis_code'])
        # A missing-evidence review is consistent when the off-site replay
        # also cannot certify the target and names a non-empty gap list.
        # Its basis may be coarser (e.g. the target step itself is absent),
        # but it is never mistaken for a certified rejection.
        missing_match = (review['verdict'] == 'evidence_missing'
                         and derived['verdict'] == 'evidence_missing'
                         and bool(derived['gaps'])
                         and bool(json.loads(review['missing'])))
        refs = {json.dumps(ref, sort_keys=True) for ref in derived['evidence']}
        available = {json.dumps({'type': 'event', 'event_id': r['event_id']}, sort_keys=True)
                     for r in rows}
        available |= {json.dumps({'type': 'handoff', 'handoff_id': h['handoff_id']},
                                 sort_keys=True) for h in handoffs}
        dangling = sorted(refs - available)
        results.append({'target_event': review['target_event'],
                        'stored_verdict': review['verdict'],
                        'stored_basis': review['basis_code'],
                        'derived_verdict': derived['verdict'],
                        'derived_basis': derived['basis_code'],
                        'derived_decision': derived['decision'],
                        'gaps': derived['gaps'],
                        'dangling_evidence': dangling,
                        'consistent': (verified_match or missing_match) and not dangling})
    return {'decision': 'packet_verified',
            'consistent': all(r['consistent'] for r in results), 'reviews': results}


def handle(db, command):
    op = command['op']
    if op == 'open':
        if command['capacity'] < 1:
            return {'decision': 'invalid_capacity'}
        mode = command.get('mode', EMPTY)
        if mode not in (EMPTY, HANDOFF):
            return {'decision': 'invalid_mode'}
        db.execute('INSERT INTO retention_packets VALUES(?,?,?)',
                   (command['id'], command['capacity'], mode))
        return {'decision': 'packet_open', 'mode': mode}
    packet = one(db, 'SELECT * FROM retention_packets WHERE id=?', (command['packet'],))
    if not packet:
        return {'decision': 'unknown_packet'}
    if op == 'keep':
        event = one(db, 'SELECT seq,subsystem,payload,result FROM events WHERE event_id=?',
                    (command['event'],))
        if not event or event['subsystem'] == 'retention':
            return {'decision': 'unknown_controller_event'}
        size = _event_bytes(event)
        if one(db, 'SELECT 1 FROM retention_items WHERE packet=? AND event_id=?',
               (packet['id'], command['event'])):
            return {'decision': 'already_retained'}
        if _packet_bytes(db, packet['id']) + size > packet['capacity']:
            return {'decision': 'packet_full'}
        db.execute('INSERT INTO retention_items VALUES(?,?,?,?)',
                   (packet['id'], command['event'], event['seq'], size))
        return {'decision': 'event_retained', 'bytes': size}
    if op == 'register_handoff':
        if packet['mode'] != HANDOFF:
            return {'decision': 'handoff_not_approved'}
        fact = command['handoff']
        covers = fact.get('covers')
        if (not isinstance(covers, list) or not covers
                or any(set(scope) - {'kind', 'plan', 'step', 'domain', 'term',
                                     'resource', 'present', 'depends'}
                       for scope in covers)
                or any(scope['kind'] not in ('action_step', 'leadership_term',
                                             'desired_revision') for scope in covers)):
            return {'decision': 'invalid_handoff_scope'}
        record = {'id': fact['id'], 'at': fact['at'], 'source': fact['source'],
                  'covers': covers}
        size = _handoff_bytes(record)
        if one(db, 'SELECT 1 FROM retention_handoffs WHERE packet=? AND handoff_id=?',
               (packet['id'], fact['id'])):
            return {'decision': 'already_registered'}
        if _packet_bytes(db, packet['id']) + size > packet['capacity']:
            return {'decision': 'packet_full'}
        db.execute('INSERT INTO retention_handoffs VALUES(?,?,?,?,?,?)', (
            packet['id'], fact['id'], fact['at'], fact['source'],
            json.dumps(covers, ensure_ascii=False, sort_keys=True), size))
        return {'decision': 'handoff_registered', 'bytes': size}
    if op == 'review':
        if 'targets' in command:
            targets = [(t['event'], t['priority']) for t in command['targets']]
        else:
            targets = [(command['target'], command.get('priority', 0))]
        return _plan_reviews(db, packet, targets)
    if op == 'verify':
        return _verify_packet(db, packet['id'])
    if op == 'inspect':
        items = many(db, '''SELECT i.event_id,i.seq,i.size,e.subsystem
            FROM retention_items i JOIN events e ON e.event_id=i.event_id
            WHERE i.packet=? ORDER BY i.seq''', (packet['id'],))
        handoffs = many(db, 'SELECT handoff_id,at_ts,source,covers,size FROM retention_handoffs WHERE packet=?',
                        (packet['id'],))
        reviews = many(db, 'SELECT * FROM retention_reviews WHERE packet=? ORDER BY priority,target_event',
                       (packet['id'],))
        return {'decision': 'packet_ready', 'mode': packet['mode'],
                'capacity': packet['capacity'], 'items': items,
                'handoffs': handoffs,
                'reviews': [{'target_event': r['target_event'], 'priority': r['priority'],
                             'decision': r['decision'], 'basis_code': r['basis_code'],
                             'verdict': r['verdict'],
                             'evidence': json.loads(r['evidence']),
                             'missing': json.loads(r['missing'])} for r in reviews],
                'bytes': _packet_bytes(db, packet['id'])}
    return {'decision': 'unknown_operation'}


def run(db, command):
    return act(db, 'retention', command, handle)

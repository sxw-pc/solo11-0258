"""Per-field control handoff in front of an unmodifiable legacy mode sidecar.

The legacy controller owns one effective admission switch and only submits a
holistic ``mode`` to the local executor.  A mode is a whole-tuple write:
``drain`` means ``(admit=False, drain=True)`` and ``serve`` means
``(admit=True, drain=False)``.  The legacy sidecar cannot be upgraded: it keeps
its own persistent queue, only understands one ``mode``, and only returns
generic ``applied`` receipts with no field detail.

The new capability added between controller and local executor is a
coordination channel that registers the sidecar, records the durable queue
cursor, and fences writes at application time by *field grant*.  Business teams
can therefore be given independent control of ``admit`` without changing the
sidecar payloads.  The tuple the new side actually stores is the source of
truth; a legacy projection or an old generic receipt never rewrites a field
whose control has moved.
"""
from .lease import current
from .store import act, one, many

SCHEMA = '''
CREATE TABLE IF NOT EXISTS fc_entities(
  domain TEXT NOT NULL, resource TEXT NOT NULL, active_incarnation TEXT NOT NULL,
  PRIMARY KEY(domain,resource));
CREATE TABLE IF NOT EXISTS fc_incarnations(
  id TEXT PRIMARY KEY, domain TEXT NOT NULL, resource TEXT NOT NULL,
  seq INTEGER NOT NULL, executor TEXT NOT NULL, state TEXT NOT NULL,
  fence_term INTEGER, fence_seq INTEGER);
CREATE TABLE IF NOT EXISTS fc_field_grants(
  incarnation TEXT NOT NULL, field TEXT NOT NULL, holder TEXT NOT NULL,
  granted_event TEXT NOT NULL, PRIMARY KEY(incarnation,field));
CREATE TABLE IF NOT EXISTS fc_field_states(
  incarnation TEXT PRIMARY KEY, admit INTEGER NOT NULL, drain INTEGER NOT NULL,
  updated_at INTEGER);
CREATE TABLE IF NOT EXISTS fc_executors(
  id TEXT PRIMARY KEY, kind TEXT NOT NULL, host_incarnation TEXT,
  applied_seq INTEGER NOT NULL, mode TEXT);
CREATE TABLE IF NOT EXISTS fc_sidecar_queue(
  id TEXT PRIMARY KEY, executor TEXT NOT NULL, seq INTEGER NOT NULL,
  incarnation TEXT NOT NULL, step TEXT, term INTEGER, token TEXT,
  mode TEXT NOT NULL, state TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS fc_handoffs(
  id TEXT PRIMARY KEY, domain TEXT NOT NULL, resource TEXT NOT NULL,
  term INTEGER NOT NULL, strategy TEXT NOT NULL, old_incarnation TEXT,
  new_incarnation TEXT);
CREATE TABLE IF NOT EXISTS fc_writes(
  id TEXT PRIMARY KEY, incarnation TEXT NOT NULL, actor TEXT NOT NULL,
  field TEXT, admit INTEGER, drain INTEGER, origin TEXT NOT NULL, at INTEGER);
'''
TABLES = ['fc_entities', 'fc_incarnations', 'fc_field_grants', 'fc_field_states',
          'fc_executors', 'fc_sidecar_queue', 'fc_handoffs', 'fc_writes']

# Legacy holistic mode -> whole (admit, drain) tuple.  There is deliberately no
# legacy mode for (True, True): only the field-aware new side can represent it.
MODE_TUPLE = {'drain': (False, True), 'serve': (True, False)}
_FIELDS = ('admit', 'drain')


def _entity(db, x):
    return one(db, 'SELECT * FROM fc_entities WHERE domain=? AND resource=?',
               (x['domain'], x['resource']))


def _incarnation(db, inc_id):
    return one(db, 'SELECT * FROM fc_incarnations WHERE id=?', (inc_id,))


def _grants(db, incarnation_id):
    return {row['field']: row for row in many(
        db, 'SELECT * FROM fc_field_grants WHERE incarnation=?', (incarnation_id,))}


def _state(db, incarnation_id):
    return one(db, 'SELECT * FROM fc_field_states WHERE incarnation=?', (incarnation_id,))


def _pending(db, executor):
    return one(db, "SELECT COUNT(*) n FROM fc_sidecar_queue WHERE executor=? AND state='queued'",
               (executor,))['n']


def _record_write(db, x, incarnation_id, actor, origin, field, admit, drain):
    db.execute('INSERT INTO fc_writes VALUES(?,?,?,?,?,?,?,?)',
               (x['id'], incarnation_id, actor, field, admit, drain, origin, x.get('at')))


def _put_state(db, incarnation_id, admit, drain, at):
    if _state(db, incarnation_id):
        db.execute('UPDATE fc_field_states SET admit=?,drain=?,updated_at=? WHERE incarnation=?',
                   (int(admit), int(drain), at, incarnation_id))
    else:
        db.execute('INSERT INTO fc_field_states VALUES(?,?,?,?)',
                   (incarnation_id, int(admit), int(drain), at))


def _executor_op(db, x, op):
    executor = one(db, 'SELECT * FROM fc_executors WHERE id=?', (x['executor'],))
    if not executor:
        return {'decision': 'unknown_executor'}
    hosted = _incarnation(db, executor['host_incarnation']) if executor['host_incarnation'] else None
    active = None
    if hosted:
        entity = one(db, 'SELECT * FROM fc_entities WHERE domain=? AND resource=?',
                     (hosted['domain'], hosted['resource']))
        active = _incarnation(db, entity['active_incarnation']) if entity else None
    if op == 'restart':
        # The persistent queue survives; the in-memory mode projection is lost.
        db.execute('UPDATE fc_executors SET mode=NULL WHERE id=?', (x['executor'],))
        return {'decision': 'sidecar_restarted', 'queued': _pending(db, x['executor'])}
    if op == 'probe':
        # New coordination read: the echoed mode is explicitly untrusted, while
        # the durable queue cursor (maintained outside the unmodifiable sidecar)
        # is authoritative evidence about the execution boundary.
        return {'decision': 'probed', 'executor': x['executor'], 'mode_echo': executor['mode'],
                'applied_seq': executor['applied_seq'], 'queued': _pending(db, x['executor']),
                'hosts': executor['host_incarnation'],
                'hosts_active': bool(active and executor['host_incarnation'] == active['id'])}
    if not hosted:
        return {'decision': 'unknown_executor'}
    if op == 'read':
        # Legacy read round-trip.  The sidecar answers from its last applied mode
        # and may be stale (restarted with a queued item, or a newer field-aware
        # write happened).  The mode is a projection, never a safety decision.
        if not active or executor['host_incarnation'] != active['id']:
            return {'decision': 'unknown_executor'}
        state = _state(db, active['id'])
        projected = MODE_TUPLE.get(executor['mode'])
        stale = projected is None or list(projected) != [bool(state['admit']), bool(state['drain'])]
        return {'decision': 'legacy_read', 'mode': executor['mode'], 'stale': stale}
    if op == 'apply':
        # The new coordination layer applies the oldest durable queue item.
        item = one(db,
                   "SELECT * FROM fc_sidecar_queue WHERE executor=? AND state='queued' ORDER BY seq LIMIT 1",
                   (x['executor'],))
        if not item:
            return {'decision': 'nothing_queued'}
        target = _incarnation(db, item['incarnation'])
        state = _state(db, target['id'])
        mode_admit, mode_drain = MODE_TUPLE[item['mode']]
        grants = _grants(db, target['id'])
        admit, drain, filtered = state['admit'], state['drain'], False
        for field, wanted in (('admit', mode_admit), ('drain', mode_drain)):
            if grants[field]['holder'] == 'legacy-controller':
                if field == 'admit':
                    admit = wanted
                else:
                    drain = wanted
            else:
                # The field's control has moved.  The sidecar still gets a generic
                # applied receipt for its mode write, but the actual tuple keeps
                # the value written by the real field controller.
                filtered = True
        _put_state(db, target['id'], admit, drain, x.get('at'))
        db.execute("UPDATE fc_sidecar_queue SET state='applied' WHERE id=?", (item['id'],))
        db.execute('UPDATE fc_executors SET applied_seq=?,mode=? WHERE id=?',
                   (item['seq'], item['mode'], x['executor']))
        _record_write(db, x, target['id'], 'legacy-controller', 'legacy-mode', None, admit, drain)
        # Generic, field-agnostic receipt: the sidecar cannot say which fields moved.
        return {'decision': 'applied', 'effect': 'applied', 'seq': item['seq'],
                'incarnation': target['id'], 'filtered': bool(filtered)}
    return {'decision': 'unknown_operation'}


def handle(db, x):
    op = x['op']
    if op == 'executor':
        if x['kind'] not in ('legacy-sidecar', 'isolated-sidecar'):
            return {'decision': 'unknown_executor_kind'}
        if one(db, 'SELECT 1 FROM fc_executors WHERE id=?', (x['id'],)):
            return {'decision': 'executor_exists'}
        db.execute('INSERT INTO fc_executors VALUES(?,?,?,?,?)',
                   (x['id'], x['kind'], None, 0, None))
        return {'decision': 'executor_registered', 'executor': x['id']}

    if op == 'entity':
        executor = one(db, "SELECT * FROM fc_executors WHERE id=? AND kind='legacy-sidecar'",
                       (x['executor'],))
        if not executor:
            return {'decision': 'unknown_executor'}
        if _entity(db, x):
            return {'decision': 'entity_exists'}
        inc_id = f"{x['domain']}:{x['resource']}:inc-1"
        db.execute('INSERT INTO fc_entities VALUES(?,?,?)',
                   (x['domain'], x['resource'], inc_id))
        db.execute('INSERT INTO fc_incarnations(id,domain,resource,seq,executor,state,fence_term,fence_seq) VALUES(?,?,?,?,?,?,?,?)',
                   (inc_id, x['domain'], x['resource'], 1, x['executor'], 'active', None, None))
        # The legacy controller starts holding both fields of the single switch.
        for field in _FIELDS:
            db.execute('INSERT INTO fc_field_grants VALUES(?,?,?,?)',
                       (inc_id, field, 'legacy-controller', x['event_id']))
        # Same input as the brief: the switch begins at (False, True).
        _put_state(db, inc_id, False, True, x.get('at'))
        db.execute('UPDATE fc_executors SET host_incarnation=? WHERE id=?',
                   (inc_id, x['executor']))
        return {'decision': 'entity_registered', 'incarnation': inc_id,
                'tuple': [False, True]}

    # Executor-keyed operations name no domain/resource; the executor's hosted
    # incarnation identifies the object.
    if op in ('apply', 'read', 'probe', 'restart'):
        return _executor_op(db, x, op)

    entity = _entity(db, x)
    if not entity:
        return {'decision': 'unknown_entity'}
    active = _incarnation(db, entity['active_incarnation'])

    if op == 'enqueue':
        # Bind the holistic write to the exact dispatched plan step.  A plan can
        # already be stale (a newer desired revision arrived after dispatch): the
        # source behavior keeps the step's term/token valid, so the queued write
        # remains a real, possibly-overwriting in-flight effect.
        step = one(db, 'SELECT * FROM action_steps WHERE id=?', (x['step'],))
        plan = one(db, 'SELECT * FROM action_plans WHERE id=?', (step['plan_id'],)) if step else None
        # A step may already be confirmed by a generic receipt (or its plan stale):
        # neither stops the unmodifiable sidecar from accepting another holistic
        # mode write.  Only the term/token binding to the real plan is checked.
        if (not step or not plan or plan['domain_id'] != x['domain']
                or x['term'] != plan['term'] or x['token'] != step['token']
                or x['mode'] not in MODE_TUPLE):
            return {'decision': 'enqueue_rejected'}
        executor = one(db, 'SELECT * FROM fc_executors WHERE id=?', (x['executor'],))
        if not executor:
            return {'decision': 'unknown_executor'}
        # The durable queue item names the incarnation currently hosted on that
        # sidecar.  After an isolate handoff the old sidecar only hosts a retired
        # incarnation, so its queue can never reach the new object identity.
        target = _incarnation(db, executor['host_incarnation']) if executor['host_incarnation'] else None
        if not target or target['domain'] != x['domain'] or target['resource'] != x['resource']:
            return {'decision': 'executor_not_hosting_entity'}
        seq = one(db, 'SELECT COALESCE(MAX(seq),0)+1 next FROM fc_sidecar_queue WHERE executor=?',
                  (x['executor'],))['next']
        db.execute('INSERT INTO fc_sidecar_queue(id,executor,seq,incarnation,step,term,token,mode,state) VALUES(?,?,?,?,?,?,?,?,?)',
                   (x['id'], x['executor'], seq, target['id'], x['step'], x['term'],
                    x['token'], x['mode'], 'queued'))
        return {'decision': 'legacy_queued', 'seq': seq, 'incarnation': target['id']}

    if op == 'handoff':
        term = current(db, x['domain'], x['at'])
        if not term or term['holder'] != x['holder']:
            return {'decision': 'handoff_denied'}
        if x['strategy'] not in ('combined', 'isolate', 'drain-wait'):
            return {'decision': 'unknown_strategy'}
        old_exec = one(db, 'SELECT * FROM fc_executors WHERE id=?', (active['executor'],))
        state = _state(db, active['id'])

        if x['strategy'] == 'combined':
            # Supervisor keeps the sidecar in combined control: both fields stay
            # with the legacy controller and no business grant is created.
            db.execute('INSERT INTO fc_handoffs VALUES(?,?,?,?,?,?,?)',
                       (x['id'], x['domain'], x['resource'], term['term'], 'combined',
                        active['id'], None))
            return {'decision': 'combined_retained', 'incarnation': active['id'],
                    'tuple': [bool(state['admit']), bool(state['drain'])]}

        if x['strategy'] == 'isolate':
            # Verifiable physical isolation: a brand-new incarnation on an
            # isolated sidecar.  The old sidecar keeps hosting the retired
            # incarnation, so queued/restarted holistic writes cannot reach the
            # new object identity even if they later apply.
            iso = one(db, "SELECT * FROM fc_executors WHERE id=? AND kind='isolated-sidecar'",
                      (x['executor'],))
            if not iso:
                return {'decision': 'unknown_executor'}
            new_id = f"{x['domain']}:{x['resource']}:inc-{active['seq'] + 1}"
            db.execute('INSERT INTO fc_incarnations(id,domain,resource,seq,executor,state,fence_term,fence_seq) VALUES(?,?,?,?,?,?,?,?)',
                       (new_id, x['domain'], x['resource'], active['seq'] + 1,
                        x['executor'], 'active', term['term'], 0))
            db.execute("UPDATE fc_incarnations SET state='retired' WHERE id=?", (active['id'],))
            db.execute('UPDATE fc_entities SET active_incarnation=? WHERE domain=? AND resource=?',
                       (new_id, x['domain'], x['resource']))
            _put_state(db, new_id, state['admit'], state['drain'], x.get('at'))
            db.execute('INSERT INTO fc_field_grants VALUES(?,?,?,?)',
                       (new_id, 'admit', x['holder'], x['event_id']))
            db.execute('INSERT INTO fc_field_grants VALUES(?,?,?,?)',
                       (new_id, 'drain', 'legacy-controller', x['event_id']))
            db.execute('UPDATE fc_executors SET host_incarnation=? WHERE id=?',
                       (new_id, x['executor']))
            db.execute('INSERT INTO fc_handoffs VALUES(?,?,?,?,?,?,?)',
                       (x['id'], x['domain'], x['resource'], term['term'], 'isolate',
                        active['id'], new_id))
            return {'decision': 'admit_delivered_isolated', 'incarnation': new_id,
                    'tuple': [bool(state['admit']), bool(state['drain'])]}

        # drain-wait: keep one identity but only transfer admit once the
        # execution boundary is provably drained via the coordination cursor.
        if _pending(db, old_exec['id']):
            # A queued holistic write may still overwrite admit: the new side
            # cannot promise independent control yet.  A stale plan or an old
            # generic receipt does not change this.
            return {'decision': 'boundary_unproven', 'queued': _pending(db, old_exec['id'])}
        db.execute("UPDATE fc_field_grants SET holder=?,granted_event=? WHERE incarnation=? AND field='admit'",
                   (x['holder'], x['event_id'], active['id']))
        db.execute('UPDATE fc_incarnations SET fence_term=?,fence_seq=COALESCE(fence_seq,0) WHERE id=?',
                   (term['term'], active['id']))
        db.execute('INSERT INTO fc_handoffs VALUES(?,?,?,?,?,?,?)',
                   (x['id'], x['domain'], x['resource'], term['term'], 'drain-wait',
                    active['id'], active['id']))
        return {'decision': 'admit_delivered_boundary', 'incarnation': active['id'],
                'tuple': [bool(state['admit']), bool(state['drain'])]}

    if op == 'write':
        # Field-aware write.  A field changes only if the actor actually controls
        # it: admit requires its per-field grant; drain remains the sidecar's
        # legitimate move and is accepted from the current fenced leader through
        # this field-aware channel (the legacy holistic mode path is filtered
        # instead, so old SDK rewrites can never touch a transferred field).
        grants = _grants(db, active['id'])
        state = _state(db, active['id'])
        changes = {field: x[field] for field in _FIELDS if field in x}
        term = current(db, x['domain'], x['at'])
        leader = bool(term and term['holder'] == x['holder'])
        for field in changes:
            if field == 'admit' and grants['admit']['holder'] != x['holder']:
                return {'decision': 'field_control_denied', 'field': field,
                        'controller': grants[field]['holder']}
            if field == 'drain' and not leader:
                return {'decision': 'field_control_denied', 'field': 'drain',
                        'controller': 'fenced-leader'}
        admit = changes.get('admit', bool(state['admit']))
        drain = changes.get('drain', bool(state['drain']))
        _put_state(db, active['id'], admit, drain, x.get('at'))
        _record_write(db, x, active['id'], x['holder'],
                      'business' if len(changes) == 1 else 'business-tuple',
                      next(iter(changes), None), int(admit), int(drain))
        return {'decision': 'field_written', 'incarnation': active['id'],
                'tuple': [admit, drain]}

    if op == 'snapshot':
        state = _state(db, active['id'])
        grants = _grants(db, active['id'])
        return {'decision': 'snapshot', 'incarnation': active['id'],
                'tuple': [bool(state['admit']), bool(state['drain'])],
                'controllers': {field: grants[field]['holder'] for field in _FIELDS}}

    if op == 'recover':
        # Recovery verdict from a restored snapshot.  Historical acks and the
        # current legacy SDK mode projection are explicitly insufficient; the
        # verdict rests on the durable queue cursor (new coordination channel)
        # and incarnation fencing.
        old_exec = one(db, 'SELECT * FROM fc_executors WHERE id=?', (active['executor'],))
        queued = _pending(db, old_exec['id']) if old_exec else 0
        grants = _grants(db, active['id'])
        # On an isolated sidecar the retired legacy identity cannot reach the
        # active incarnation.  Otherwise the boundary is proven only when the
        # sidecar's persistent queue is genuinely empty.
        isolated = old_exec is None or old_exec['kind'] == 'isolated-sidecar'
        proven = isolated or queued == 0
        return {'decision': 'recovered', 'incarnation': active['id'],
                'queued_legacy_writes': queued, 'isolated': isolated,
                'boundary_proven': proven,
                'controllers': {field: grants[field]['holder'] for field in _FIELDS}}

    return {'decision': 'unknown_operation'}


def run(db, x):
    return act(db, 'field_control', x, handle)

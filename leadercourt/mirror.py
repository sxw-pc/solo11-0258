"""Offline node-local mirror, recoverable migration and switch planning.

The module is intentionally standard-library only.  Besides the original
digest-deduplicated layer/pin/eviction command surface, it provides a durable
migration execution path:

``source_register`` -> ``plan_migration`` -> ``pull_declaration`` ->
``restore_declaration`` (deltas only) -> ``verify_declaration`` ->
``publish_switch`` -> ``handoff_reader`` -> ``evict``.

Shard payloads and completion receipts live in SQLite so closing/reopening the
database is the simulated process restart.  A declaration marked "started" is
never treated as readable; only a row in ``mirror_layers`` is readable.
"""
from __future__ import annotations

import base64
import binascii
import hashlib
import json

from .store import act, many, one

SCHEMA = '''
CREATE TABLE IF NOT EXISTS mirrors(id TEXT PRIMARY KEY, domain TEXT NOT NULL, capacity INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS mirror_layers(
  mirror TEXT NOT NULL, digest TEXT NOT NULL, bytes INTEGER NOT NULL, PRIMARY KEY(mirror,digest));
CREATE TABLE IF NOT EXISTS mirror_pins(
  mirror TEXT NOT NULL, resource TEXT NOT NULL, digest TEXT NOT NULL, PRIMARY KEY(mirror,resource,digest));
CREATE TABLE IF NOT EXISTS mirror_stats(
  mirror TEXT PRIMARY KEY, peak_bytes INTEGER NOT NULL, network_bytes INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS mirror_views(
  mirror TEXT NOT NULL, resource TEXT NOT NULL, digest TEXT NOT NULL, state TEXT NOT NULL,
  updated_event TEXT NOT NULL, PRIMARY KEY(mirror,resource));
CREATE TABLE IF NOT EXISTS mirror_manifests(
  mirror TEXT NOT NULL, resource TEXT NOT NULL, revision TEXT NOT NULL, digest TEXT NOT NULL,
  bytes INTEGER NOT NULL, layers_json TEXT NOT NULL, approved INTEGER NOT NULL,
  PRIMARY KEY(mirror,resource,revision));
CREATE TABLE IF NOT EXISTS mirror_readers(
  mirror TEXT NOT NULL, reader TEXT NOT NULL, resource TEXT NOT NULL, digest TEXT NOT NULL,
  opened_event TEXT NOT NULL, PRIMARY KEY(mirror,reader));
CREATE TABLE IF NOT EXISTS mirror_blobs(
  mirror TEXT NOT NULL, digest TEXT NOT NULL, data BLOB NOT NULL, PRIMARY KEY(mirror,digest));
CREATE TABLE IF NOT EXISTS mirror_sources(
  mirror TEXT NOT NULL, source_id TEXT NOT NULL, resource TEXT NOT NULL, target_digest TEXT NOT NULL,
  target_bytes INTEGER NOT NULL, kind TEXT NOT NULL, base_digest TEXT, payload BLOB,
  temp_bytes INTEGER NOT NULL, network_bytes INTEGER NOT NULL, chunk_size INTEGER NOT NULL,
  approved INTEGER NOT NULL, PRIMARY KEY(mirror,source_id));
CREATE TABLE IF NOT EXISTS mirror_authorizations(
  mirror TEXT NOT NULL, auth_id TEXT NOT NULL, mode TEXT NOT NULL, resources_json TEXT NOT NULL,
  targets_json TEXT NOT NULL, version_group TEXT, state TEXT NOT NULL, at INTEGER,
  PRIMARY KEY(mirror,auth_id));
CREATE TABLE IF NOT EXISTS mirror_plans(
  mirror TEXT NOT NULL, plan_id TEXT NOT NULL, auth_id TEXT NOT NULL, mode TEXT NOT NULL,
  status TEXT NOT NULL, peak_bytes INTEGER, network_bytes INTEGER, selected_json TEXT,
  candidates_json TEXT, rejected_json TEXT, PRIMARY KEY(mirror,plan_id));
CREATE TABLE IF NOT EXISTS mirror_declarations(
  mirror TEXT NOT NULL, declaration_id TEXT NOT NULL, resource TEXT NOT NULL, source_id TEXT NOT NULL,
  kind TEXT NOT NULL, target_digest TEXT NOT NULL, target_bytes INTEGER NOT NULL,
  base_digest TEXT, temp_digest TEXT, temp_bytes INTEGER NOT NULL, chunk_size INTEGER NOT NULL,
  state TEXT NOT NULL, event_id TEXT NOT NULL, PRIMARY KEY(mirror,declaration_id));
CREATE TABLE IF NOT EXISTS mirror_allocations(
  mirror TEXT NOT NULL, digest TEXT NOT NULL, kind TEXT NOT NULL, bytes INTEGER NOT NULL,
  declaration_id TEXT NOT NULL, PRIMARY KEY(mirror,digest));
CREATE TABLE IF NOT EXISTS mirror_shards(
  mirror TEXT NOT NULL, declaration_id TEXT NOT NULL, role TEXT NOT NULL, ordinal INTEGER NOT NULL,
  byte_count INTEGER NOT NULL, checksum TEXT NOT NULL, data BLOB NOT NULL, receipt_id TEXT,
  PRIMARY KEY(mirror,declaration_id,role,ordinal));
CREATE TABLE IF NOT EXISTS mirror_receipts(
  receipt_id TEXT PRIMARY KEY, mirror TEXT NOT NULL, declaration_id TEXT NOT NULL, role TEXT NOT NULL,
  ordinal INTEGER NOT NULL, checksum TEXT NOT NULL, byte_count INTEGER NOT NULL,
  event_id TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS mirror_switch_points(
  point_id TEXT PRIMARY KEY, mirror TEXT NOT NULL, auth_id TEXT NOT NULL, mode TEXT NOT NULL,
  resources_json TEXT NOT NULL, before_json TEXT NOT NULL, after_json TEXT NOT NULL,
  event_id TEXT NOT NULL, at INTEGER
);
'''
TABLES = [
    'mirrors', 'mirror_layers', 'mirror_pins', 'mirror_stats', 'mirror_views',
    'mirror_manifests', 'mirror_readers', 'mirror_blobs', 'mirror_sources',
    'mirror_authorizations', 'mirror_plans', 'mirror_declarations',
    'mirror_allocations', 'mirror_shards', 'mirror_receipts', 'mirror_switch_points',
]


# ---------------------------------------------------------------------------
# Small pure helpers
# ---------------------------------------------------------------------------

def digest_bytes(data):
    return 'sha256:' + hashlib.sha256(data).hexdigest()


def decode_b64(value):
    if not isinstance(value, str):
        raise ValueError('base64 string required')
    return base64.b64decode(value.encode('ascii'), validate=True)


def used_bytes(db, mirror_id):
    row = one(db, '''
      SELECT
        COALESCE((SELECT SUM(bytes) FROM mirror_layers WHERE mirror=?), 0)
        + COALESCE((
          SELECT SUM(a.bytes)
          FROM mirror_allocations a
          WHERE a.mirror=?
            AND NOT EXISTS (
              SELECT 1 FROM mirror_layers l
              WHERE l.mirror=a.mirror AND l.digest=a.digest)), 0) AS used
    ''', (mirror_id, mirror_id))
    return row['used'] if row else 0


def ensure_stats(db, mirror_id):
    row = one(db, 'SELECT * FROM mirror_stats WHERE mirror=?', (mirror_id,))
    if row:
        return row
    used = used_bytes(db, mirror_id)
    db.execute('INSERT INTO mirror_stats(mirror,peak_bytes,network_bytes) VALUES(?,?,0)',
               (mirror_id, used))
    return one(db, 'SELECT * FROM mirror_stats WHERE mirror=?', (mirror_id,))


def refresh_peak(db, mirror_id):
    stats = ensure_stats(db, mirror_id)
    used = used_bytes(db, mirror_id)
    if used > stats['peak_bytes']:
        db.execute('UPDATE mirror_stats SET peak_bytes=? WHERE mirror=?', (used, mirror_id))
        stats = one(db, 'SELECT * FROM mirror_stats WHERE mirror=?', (mirror_id,))
    return snapshot(db, mirror_id, stats=stats, used=used)


def snapshot(db, mirror_id, stats=None, used=None):
    mirror = one(db, 'SELECT capacity FROM mirrors WHERE id=?', (mirror_id,))
    stats = stats or ensure_stats(db, mirror_id)
    used = used if used is not None else used_bytes(db, mirror_id)
    return {
        'capacity': mirror['capacity'] if mirror else None,
        'used_bytes': used,
        'available_bytes': mirror['capacity'] - used if mirror else None,
        'peak_bytes': stats['peak_bytes'],
        'network_bytes': stats['network_bytes'],
    }


def add_network(db, mirror_id, count):
    ensure_stats(db, mirror_id)
    db.execute('UPDATE mirror_stats SET network_bytes=network_bytes+? WHERE mirror=?',
               (count, mirror_id))


def member_present(db, domain, resource):
    return bool(one(db, 'SELECT 1 FROM domain_members WHERE domain_id=? AND resource=?',
                    (domain, resource)))


def readable_digests(db, mirror_id):
    return {row['digest']: row['bytes']
            for row in many(db, 'SELECT digest,bytes FROM mirror_layers WHERE mirror=?',
                            (mirror_id,))}


def visible_versions(db, mirror_id):
    return {row['resource']: row['digest']
            for row in many(db, 'SELECT resource,digest FROM mirror_views WHERE mirror=? ORDER BY resource',
                            (mirror_id,))}


def _chunk(data, size):
    size = max(1, int(size))
    return [data[i:i + size] for i in range(0, len(data), size)]


def _apply_demo_patch(base, patch):
    """Execute the tiny offline patch format: repeated (offset, xor-mask)."""
    out = bytearray(base)
    if len(patch) % 2:
        raise ValueError('odd patch length')
    for i in range(0, len(patch), 2):
        offset, mask = patch[i], patch[i + 1]
        if offset >= len(out):
            raise ValueError('patch offset outside base')
        out[offset] ^= mask
    return bytes(out)


# ---------------------------------------------------------------------------
# Source/order search.  This is deliberately pure so tests can shuffle source
# rows and prove that ordering is discovered rather than assumed.
# ---------------------------------------------------------------------------

def search_migration(*, capacity, layer_sizes, old_digests, target_digests, target_sizes,
                     sources, mode, pin_pairs=(), eligible=None):
    resources = list(target_digests)
    target_set = set(target_digests.values())
    sizes = dict(layer_sizes)
    sizes.update(target_sizes or {})
    pin_pairs = {(r, d) for r, d in pin_pairs}
    eligible = set(resources if eligible is None else eligible)
    sources_by_resource = {r: [] for r in resources}
    for src in sources:
        sources_by_resource.setdefault(src['resource'], []).append(src)

    solutions = []
    rejected = []
    reject_keys = set()

    def reject(stage, src, reason, used=None, required=None, extra=None):
        rec = {
            'stage': stage,
            'source_id': (src or {}).get('source_id'),
            'resource': (src or {}).get('resource'),
            'kind': (src or {}).get('kind'),
            'reason': reason,
        }
        if used is not None:
            rec['used_bytes'] = used
        if required is not None:
            rec['required_peak_bytes'] = required
            rec['capacity'] = capacity
        if extra:
            rec.update(extra)
        key = json.dumps(rec, sort_keys=True)
        if key not in reject_keys:
            reject_keys.add(key)
            rejected.append(rec)

    def used_now(layers, allocs):
        total = sum(sizes[d] for d in layers)
        for digest, count in allocs.items():
            if digest not in layers:
                total += count
        return total

    def pinned(digest, released):
        return any(d == digest and r not in released for r, d in pin_pairs)

    def owner_unreleased(digest, released):
        return any(old_digests.get(r) == digest and r not in released for r in resources)

    def dfs(layers, allocs, phases, published, released, evicted, network, peak, steps):
        if len(solutions) >= 512 or len(steps) > 40:
            return

        if all(r in published for r in resources) and all(r in released for r in resources):
            pending_old = []
            for r in resources:
                digest = old_digests.get(r)
                if (digest and digest in layers and digest not in evicted
                        and digest not in target_set and not pinned(digest, released)):
                    pending_old.append(digest)
            if not pending_old:
                prepare_order = []
                publish_positions = []
                for pos, step in enumerate(steps):
                    if step.get('op', '').startswith('pull') and step.get('resource') in resources:
                        if step['resource'] not in prepare_order:
                            prepare_order.append(step['resource'])
                    if step.get('op') == 'publish_switch' and step.get('resource'):
                        publish_positions.append(pos)
                    if step.get('op') == 'publish_switch' and step.get('mode') == 'group':
                        publish_positions.append(pos)
                order_score = tuple(resources.index(r) for r in prepare_order if r in resources)
                solutions.append({
                    'steps': list(steps),
                    'network_bytes': network,
                    'peak_bytes': peak,
                    'source_choices': {r: phases.get(r, {}).get('source_id') for r in resources},
                    'prepare_order': order_score,
                    'publish_positions': tuple(publish_positions),
                })
                return

        current_used = used_now(layers, allocs)

        # Safe eviction/reclamation.  A resource's old manifest cannot be
        # evicted until that resource has been through publication/handoff,
        # even if its pin row was somehow absent.
        for digest in sorted(layers):
            if digest in target_set or digest in evicted:
                continue
            if owner_unreleased(digest, released) or pinned(digest, released):
                continue
            if any(phase.get('base_digest') == digest
                   and phase.get('state') in ('temp', 'unverified')
                   for phase in phases.values()):
                continue
            next_layers = set(layers)
            next_layers.remove(digest)
            dfs(frozenset(next_layers), dict(allocs), phases, published, released,
                evicted | {digest}, network, peak,
                steps + [{'op': 'evict', 'digest': digest, 'reclaimed_bytes': sizes.get(digest)}])

        # Verification promotes an unverified allocation to a readable layer.
        for r in resources:
            phase = phases.get(r)
            if not phase or phase.get('state') != 'unverified':
                continue
            target = target_digests[r]
            next_allocs = dict(allocs)
            next_allocs.pop(target, None)
            if phase.get('temp_digest'):
                next_allocs.pop(phase['temp_digest'], None)
            next_layers = set(layers) | {target}
            next_phases = dict(phases)
            next_phases[r] = dict(phase, state='verified')
            dfs(frozenset(next_layers), next_allocs, next_phases, published, released,
                evicted, network, peak,
                steps + [{'op': 'verify_declaration', 'resource': r,
                          'declaration_id': phase['declaration_id'], 'digest': target}])

        # A staged delta can be restored against its still-present base.
        for r in resources:
            phase = phases.get(r)
            if not phase or phase.get('state') != 'temp':
                continue
            target = target_digests[r]
            required = used_now(layers, allocs) + target_sizes[target]
            if required > capacity:
                reject('restore_delta', {'source_id': phase.get('source_id'), 'resource': r,
                                         'kind': 'delta'},
                       'target_restore_would_exceed_capacity', current_used, required)
                continue
            next_allocs = dict(allocs)
            next_allocs[target] = target_sizes[target]
            next_phases = dict(phases)
            next_phases[r] = dict(phase, state='unverified')
            dfs(layers, next_allocs, next_phases, published, released, evicted,
                network, max(peak, required),
                steps + [{'op': 'restore_declaration', 'resource': r,
                          'declaration_id': phase['declaration_id'],
                          'source_id': phase.get('source_id'), 'base_digest': phase.get('base_digest'),
                          'target_digest': target}])

        # Start one approved offline source for a resource.
        for r in resources:
            target = target_digests[r]
            if r in phases or target in layers:
                continue
            for src in sources_by_resource.get(r, []):
                if src.get('target_digest') != target:
                    continue
                kind = src['kind']
                decl_id = 'decl-' + r
                if kind == 'full':
                    size = int(src.get('target_bytes') or target_sizes[target])
                    required = current_used + size
                    if required > capacity:
                        reject('pull_full', src, 'streaming_target_would_exceed_capacity',
                               current_used, required)
                        continue
                    next_allocs = dict(allocs)
                    next_allocs[target] = size
                    phase = {'state': 'unverified', 'source_id': src['source_id'],
                             'declaration_id': decl_id, 'kind': 'full'}
                    dfs(layers, next_allocs, {**phases, r: phase}, published, released, evicted,
                        network + int(src.get('network_bytes', size)), max(peak, required),
                        steps + [{'op': 'pull_declaration', 'resource': r,
                                  'declaration_id': decl_id, 'source_id': src['source_id'],
                                  'kind': 'full', 'target_digest': target}])
                elif kind == 'delta':
                    base = src.get('base_digest')
                    temp_size = int(src.get('temp_bytes') or 0)
                    if base not in layers:
                        reject('pull_delta', src, 'delta_base_not_present', current_used)
                        continue
                    temp_digest = 'temp:' + src['source_id']
                    required = current_used + temp_size
                    if required > capacity:
                        reject('pull_delta_temp', src,
                               'delta_temp_would_exceed_capacity', current_used, required)
                        continue
                    next_allocs = dict(allocs)
                    next_allocs[temp_digest] = temp_size
                    phase = {'state': 'temp', 'source_id': src['source_id'],
                             'declaration_id': decl_id, 'kind': 'delta',
                             'base_digest': base, 'temp_digest': temp_digest}
                    dfs(layers, next_allocs, {**phases, r: phase}, published, released, evicted,
                        network + int(src.get('network_bytes', temp_size)), max(peak, required),
                        steps + [{'op': 'pull_declaration', 'resource': r,
                                  'declaration_id': decl_id, 'source_id': src['source_id'],
                                  'kind': 'delta', 'base_digest': base,
                                  'temp_bytes': temp_size}])
                else:
                    reject('source', src, 'unknown_source_kind')

        # Publication and reader handoff.
        if mode == 'independent':
            for r in resources:
                target = target_digests[r]
                if r not in published and target in layers:
                    if r not in eligible:
                        reject('publish', {'resource': r}, 'new_version_publication_revoked')
                        continue
                    dfs(layers, allocs, phases, published | {r}, released, evicted,
                        network, peak, steps + [
                            {'op': 'publish_switch', 'mode': 'independent', 'resource': r,
                             'authorization_id': None, 'digest': target}])
                if r in published and r not in released:
                    dfs(layers, allocs, phases, published, released | {r}, evicted,
                        network, peak, steps + [
                            {'op': 'handoff_reader', 'reader': 'reader-' + r,
                             'resource': r, 'from_digest': old_digests.get(r),
                             'to_digest': target}])
        elif mode == 'group':
            ready = all(target_digests[r] in layers for r in resources)
            if ready and all(r in eligible for r in resources):
                group_steps = [{'op': 'publish_switch', 'mode': 'group',
                                'authorization_id': None,
                                'resources': list(resources),
                                'digests': dict(target_digests)}]
                group_steps.extend({'op': 'handoff_reader', 'reader': 'reader-' + r,
                                    'resource': r, 'from_digest': old_digests.get(r),
                                    'to_digest': target_digests[r]} for r in resources)
                dfs(layers, allocs, phases, frozenset(resources), frozenset(resources),
                    evicted, network, peak, steps + group_steps)
            elif ready:
                rejected.append({'stage': 'publish_group', 'reason': 'new_version_publication_revoked'})
        else:
            rejected.append({'stage': 'authorization', 'reason': 'unknown_switch_mode', 'mode': mode})

    start_layers = frozenset(d for d in layer_sizes)
    start_peak = used_now(start_layers, {})
    dfs(start_layers, {}, {}, frozenset(), frozenset(), frozenset(), 0, start_peak, [])

    # Deduplicate functionally identical plans while preserving the best order.
    unique = {}
    for plan in solutions:
        signature = json.dumps({
            'choices': plan['source_choices'],
            'steps': [(s.get('op'), s.get('resource'), s.get('digest'), s.get('source_id'))
                      for s in plan['steps']],
        }, sort_keys=True)
        old = unique.get(signature)
        key = (plan['network_bytes'], plan['peak_bytes'], len(plan['steps']),
               plan['prepare_order'], plan['publish_positions'])
        if old is None or key < old['_sort_key']:
            plan['_sort_key'] = key
            unique[signature] = plan
    plans = sorted(unique.values(), key=lambda p: (
        p['network_bytes'], p['peak_bytes'], p['_sort_key'][2],
        p['prepare_order'], p['publish_positions'],
        json.dumps([(s.get('op'), s.get('resource')) for s in p['steps']])))
    for plan in plans:
        plan.pop('_sort_key', None)
        for index, step in enumerate(plan['steps'], 1):
            step['order'] = index
    return {'feasible': bool(plans), 'plans': plans, 'rejected': rejected}


# ---------------------------------------------------------------------------
# Durable shard/receipt execution helpers
# ---------------------------------------------------------------------------

def _usable_shard(db, mirror_id, declaration_id, role, ordinal, expected=None):
    row = one(db, '''
      SELECT s.*, r.receipt_id AS rcpt_id, r.checksum AS rcpt_checksum,
             r.byte_count AS rcpt_bytes
      FROM mirror_shards s
      LEFT JOIN mirror_receipts r ON r.receipt_id=s.receipt_id
      WHERE s.mirror=? AND s.declaration_id=? AND s.role=? AND s.ordinal=?
    ''', (mirror_id, declaration_id, role, ordinal))
    if not row or row['data'] is None or not row['rcpt_id']:
        return None
    data = bytes(row['data'])
    checksum = digest_bytes(data)
    if checksum != row['checksum'] or checksum != row['rcpt_checksum']:
        return None
    if row['byte_count'] != len(data) or row['rcpt_bytes'] != len(data):
        return None
    if expected is not None and data != expected:
        return None
    return row


def _write_shard(db, mirror_id, event_id, declaration_id, role, ordinal, data):
    checksum = digest_bytes(data)
    receipt_id = f'rcpt:{declaration_id}:{role}:{ordinal}'
    db.execute('DELETE FROM mirror_receipts WHERE receipt_id=?', (receipt_id,))
    db.execute('''INSERT INTO mirror_receipts
      (receipt_id,mirror,declaration_id,role,ordinal,checksum,byte_count,event_id)
      VALUES(?,?,?,?,?,?,?,?)''',
      (receipt_id, mirror_id, declaration_id, role, ordinal, checksum, len(data), event_id))
    db.execute('''INSERT INTO mirror_shards
      (mirror,declaration_id,role,ordinal,byte_count,checksum,data,receipt_id)
      VALUES(?,?,?,?,?,?,?,?)
      ON CONFLICT(mirror,declaration_id,role,ordinal) DO UPDATE SET
        byte_count=excluded.byte_count, checksum=excluded.checksum, data=excluded.data,
        receipt_id=excluded.receipt_id''',
      (mirror_id, declaration_id, role, ordinal, len(data), checksum, data, receipt_id))


def _role_bytes(db, mirror_id, declaration_id, role):
    row = one(db, '''SELECT COALESCE(SUM(byte_count),0) AS n
                     FROM mirror_shards WHERE mirror=? AND declaration_id=? AND role=?''',
              (mirror_id, declaration_id, role))
    return row['n'] if row else 0


def _set_allocation_from_role(db, mirror_id, declaration, role, digest):
    count = _role_bytes(db, mirror_id, declaration['declaration_id'], role)
    db.execute('''INSERT INTO mirror_allocations(mirror,digest,kind,bytes,declaration_id)
                  VALUES(?,?,?,?,?)
                  ON CONFLICT(mirror,digest) DO UPDATE SET
                    bytes=excluded.bytes, kind=excluded.kind,
                    declaration_id=excluded.declaration_id''',
               (mirror_id, digest, role, count, declaration['declaration_id']))
    return count


def _fetch_chunk(db, mirror_id, chunk):
    """The only simulated network boundary; offline sources need no registry."""
    add_network(db, mirror_id, len(chunk))
    return chunk


def _assemble_role(db, mirror_id, declaration_id, role):
    rows = many(db, '''SELECT ordinal,data,byte_count FROM mirror_shards
                       WHERE mirror=? AND declaration_id=? AND role=? ORDER BY ordinal''',
                (mirror_id, declaration_id, role))
    if not rows:
        return None
    if [row['ordinal'] for row in rows] != list(range(len(rows))):
        return None
    data = b''.join(bytes(row['data']) for row in rows)
    if sum(row['byte_count'] for row in rows) != len(data):
        return None
    return data


def _recover_declaration(db, mirror_id, decl):
    decl_id = decl['declaration_id']
    if decl['kind'] == 'delta' and decl['temp_digest']:
        count = _role_bytes(db, mirror_id, decl_id, 'delta')
        db.execute('''INSERT INTO mirror_allocations(mirror,digest,kind,bytes,declaration_id)
                      VALUES(?,?, 'delta_temp', ?,?)
                      ON CONFLICT(mirror,digest) DO UPDATE SET bytes=excluded.bytes''',
                   (mirror_id, decl['temp_digest'], count, decl_id))
    target_count = _role_bytes(db, mirror_id, decl_id, 'target')
    db.execute('''INSERT INTO mirror_allocations(mirror,digest,kind,bytes,declaration_id)
                  VALUES(?,?, 'target_unverified', ?,?)
                  ON CONFLICT(mirror,digest) DO UPDATE SET bytes=excluded.bytes''',
               (mirror_id, decl['target_digest'], target_count, decl_id))
    reusable = 0
    for role in ('delta', 'target'):
        rows = many(db, '''SELECT ordinal FROM mirror_shards
                           WHERE mirror=? AND declaration_id=? AND role=? ORDER BY ordinal''',
                    (mirror_id, decl_id, role))
        for row in rows:
            if _usable_shard(db, mirror_id, decl_id, role, row['ordinal']):
                shard = one(db, '''SELECT byte_count FROM mirror_shards
                                   WHERE mirror=? AND declaration_id=? AND role=? AND ordinal=?''',
                            (mirror_id, decl_id, role, row['ordinal']))
                reusable += shard['byte_count']
    return reusable


# ---------------------------------------------------------------------------
# Command handler
# ---------------------------------------------------------------------------

def handle(db, command):
    op = command['op']
    if op == 'node':
        if command['capacity'] < 1 or not one(db, 'SELECT id FROM domains WHERE id=?', (command['domain'],)):
            return {'decision': 'invalid_node'}
        db.execute('INSERT INTO mirrors VALUES(?,?,?)', (command['id'], command['domain'], command['capacity']))
        db.execute('INSERT INTO mirror_stats(mirror,peak_bytes,network_bytes) VALUES(?,0,0)',
                   (command['id'],))
        return {'decision': 'node_registered'}
    mirror = one(db, 'SELECT * FROM mirrors WHERE id=?', (command['node'],))
    if not mirror:
        return {'decision': 'unknown_node'}
    mid = mirror['id']
    layers = {layer['digest']: layer['bytes'] for layer in many(db,
        'SELECT digest,bytes FROM mirror_layers WHERE mirror=?', (mid,))}

    if op == 'fetch':
        digest, size = command['digest'], command['bytes']
        if digest in layers:
            result = {'decision': 'cache_hit' if layers[digest] == size else 'size_conflict'}
            return result
        if size <= 0 or used_bytes(db, mid) + size > mirror['capacity']:
            return {'decision': 'cache_full'}
        db.execute('INSERT INTO mirror_layers VALUES(?,?,?)', (mid, digest, size))
        refresh_peak(db, mid)
        return {'decision': 'layer_fetched', 'transferred': size}

    if op == 'seed_layer':
        digest, size = command['digest'], int(command['bytes'])
        try:
            data = decode_b64(command['content_b64'])
        except (ValueError, TypeError, binascii.Error):
            return {'decision': 'invalid_layer_payload'}
        if len(data) != size:
            return {'decision': 'length_mismatch', 'expected_bytes': size, 'actual_bytes': len(data)}
        if digest_bytes(data) != digest:
            return {'decision': 'digest_mismatch', 'expected': digest, 'actual': digest_bytes(data)}
        if digest in layers:
            if layers[digest] != size:
                return {'decision': 'size_conflict'}
            db.execute('INSERT OR IGNORE INTO mirror_blobs(mirror,digest,data) VALUES(?,?,?)',
                       (mid, digest, data))
            return {'decision': 'cache_hit', **snapshot(db, mid)}
        if size <= 0 or used_bytes(db, mid) + size > mirror['capacity']:
            return {'decision': 'cache_full', **snapshot(db, mid)}
        db.execute('INSERT INTO mirror_layers VALUES(?,?,?)', (mid, digest, size))
        db.execute('INSERT INTO mirror_blobs(mirror,digest,data) VALUES(?,?,?)', (mid, digest, data))
        result = {'decision': 'layer_seeded', 'digest': digest, 'transferred': 0}
        result.update(refresh_peak(db, mid))
        return result

    if op == 'manifest_put':
        resource = command['resource']
        revision = str(command['revision'])
        digest = command['digest']
        size = int(command['bytes'])
        layers_spec = command.get('layers') or [{'digest': digest, 'bytes': size}]
        if not isinstance(layers_spec, list) or not layers_spec:
            return {'decision': 'invalid_manifest'}
        normalized_layers = []
        total = 0
        for layer in layers_spec:
            layer_digest = layer['digest']
            layer_bytes = int(layer['bytes'])
            if layer_bytes <= 0:
                return {'decision': 'invalid_manifest_layer'}
            normalized_layers.append({'digest': layer_digest, 'bytes': layer_bytes})
            total += layer_bytes
        if total != size and not command.get('allow_layer_total_mismatch', False):
            return {'decision': 'manifest_length_mismatch',
                    'manifest_bytes': size, 'layer_total_bytes': total}
        identity = mid, resource, revision
        existing = one(db, 'SELECT * FROM mirror_manifests WHERE mirror=? AND resource=? AND revision=?',
                       identity)
        if existing and (existing['digest'] != digest or existing['bytes'] != size):
            return {'decision': 'manifest_conflict'}
        db.execute('''INSERT INTO mirror_manifests
          (mirror,resource,revision,digest,bytes,layers_json,approved)
          VALUES(?,?,?,?,?,?,?)
          ON CONFLICT(mirror,resource,revision) DO UPDATE SET
            digest=excluded.digest, bytes=excluded.bytes,
            layers_json=excluded.layers_json, approved=excluded.approved''',
          (mid, resource, revision, digest, size,
           json.dumps(normalized_layers, sort_keys=True),
           1 if command.get('approved', True) else 0))
        return {'decision': 'manifest_recorded', 'resource': resource,
                'revision': revision, 'digest': digest, 'layers': normalized_layers}

    if op == 'source_register':
        source_id = command.get('source_id') or command.get('id')
        if not command.get('approved', False):
            return {'decision': 'source_not_approved'}
        if one(db, 'SELECT 1 FROM mirror_sources WHERE mirror=? AND source_id=?', (mid, source_id)):
            return {'decision': 'source_conflict'}
        kind = command.get('kind')
        if kind not in ('full', 'delta'):
            return {'decision': 'invalid_source_kind'}
        try:
            payload = decode_b64(command['payload_b64'])
        except (KeyError, TypeError, ValueError, binascii.Error):
            return {'decision': 'invalid_source_payload'}
        target_digest = command['target_digest']
        target_bytes = int(command['target_bytes'])
        base_digest = command.get('base_digest')
        if kind == 'full':
            if len(payload) != target_bytes or digest_bytes(payload) != target_digest:
                return {'decision': 'source_digest_mismatch'}
            temp_bytes = int(command.get('temp_bytes', 0))
        else:
            if not base_digest:
                return {'decision': 'delta_base_required'}
            temp_bytes = int(command.get('temp_bytes', len(payload)))
        network_bytes = int(command.get('network_bytes', len(payload)))
        chunk_size = int(command.get('chunk_size', 1))
        if temp_bytes < 0 or network_bytes < 0 or chunk_size < 1:
            return {'decision': 'invalid_source_limits'}
        db.execute('''INSERT INTO mirror_sources
          (mirror,source_id,resource,target_digest,target_bytes,kind,base_digest,payload,
           temp_bytes,network_bytes,chunk_size,approved)
          VALUES(?,?,?,?,?,?,?,?,?,?,?,?)''',
          (mid, source_id, command['resource'], target_digest, target_bytes, kind, base_digest,
           payload, temp_bytes, network_bytes, chunk_size, 1))
        return {'decision': 'source_registered', 'source_id': source_id,
                'network_bytes': network_bytes, 'temp_bytes': temp_bytes}

    if op == 'reader_open':
        reader, resource, digest = command['reader'], command['resource'], command['digest']
        if digest not in layers:
            return {'decision': 'layer_not_readable'}
        if not member_present(db, mirror['domain'], resource):
            return {'decision': 'pin_denied', 'reason': 'resource_not_in_domain'}
        event_id = command.get('event_id', 'reader-event')
        db.execute('''INSERT INTO mirror_readers(mirror,reader,resource,digest,opened_event)
                      VALUES(?,?,?,?,?)
                      ON CONFLICT(mirror,reader) DO UPDATE SET
                        resource=excluded.resource, digest=excluded.digest''',
                   (mid, reader, resource, digest, event_id))
        db.execute('INSERT OR IGNORE INTO mirror_pins VALUES(?,?,?)', (mid, resource, digest))
        db.execute('''INSERT INTO mirror_views(mirror,resource,digest,state,updated_event)
                      VALUES(?,?,?, 'visible', ?)
                      ON CONFLICT(mirror,resource) DO NOTHING''',
                   (mid, resource, digest, event_id))
        return {'decision': 'reader_opened', 'reader': reader, 'digest': digest,
                'visible': visible_versions(db, mid)}

    if op == 'handoff_reader':
        reader = command['reader']
        session = one(db, 'SELECT * FROM mirror_readers WHERE mirror=? AND reader=?', (mid, reader))
        if not session:
            return {'decision': 'unknown_reader'}
        view = one(db, 'SELECT * FROM mirror_views WHERE mirror=? AND resource=?',
                   (mid, session['resource']))
        if not view:
            return {'decision': 'unknown_visible_version'}
        old_digest, new_digest = session['digest'], view['digest']
        if old_digest == new_digest:
            return {'decision': 'reader_already_current', 'reader': reader, 'digest': new_digest}
        other = one(db, '''SELECT 1 FROM mirror_readers
                           WHERE mirror=? AND resource=? AND digest=? AND reader<>? LIMIT 1''',
                    (mid, session['resource'], old_digest, reader))
        if not other:
            db.execute('DELETE FROM mirror_pins WHERE mirror=? AND resource=? AND digest=?',
                       (mid, session['resource'], old_digest))
        db.execute('UPDATE mirror_readers SET digest=? WHERE mirror=? AND reader=?',
                   (new_digest, mid, reader))
        db.execute('INSERT OR IGNORE INTO mirror_pins VALUES(?,?,?)',
                   (mid, session['resource'], new_digest))
        return {'decision': 'reader_handed_off', 'reader': reader,
                'resource': session['resource'], 'from_digest': old_digest,
                'to_digest': new_digest, 'visible': visible_versions(db, mid)}

    if op == 'reader_release':
        reader = command['reader']
        session = one(db, 'SELECT * FROM mirror_readers WHERE mirror=? AND reader=?', (mid, reader))
        if not session:
            return {'decision': 'unknown_reader'}
        db.execute('DELETE FROM mirror_readers WHERE mirror=? AND reader=?', (mid, reader))
        other = one(db, '''SELECT 1 FROM mirror_readers
                           WHERE mirror=? AND resource=? AND digest=? LIMIT 1''',
                    (mid, session['resource'], session['digest']))
        if not other:
            db.execute('DELETE FROM mirror_pins WHERE mirror=? AND resource=? AND digest=?',
                       (mid, session['resource'], session['digest']))
        return {'decision': 'reader_released', 'reader': reader, 'digest': session['digest']}

    if op in ('pin', 'unpin'):
        resource, digest = command['resource'], command['digest']
        if digest not in layers:
            return {'decision': 'pin_denied'}
        if op == 'pin' and not member_present(db, mirror['domain'], resource):
            return {'decision': 'pin_denied'}
        identity = mid, resource, digest
        if op == 'pin':
            db.execute('INSERT OR IGNORE INTO mirror_pins VALUES(?,?,?)', identity)
        else:
            # Explicit release remains possible after a lease/domain membership
            # change; membership only gates new pins/publication eligibility.
            db.execute('DELETE FROM mirror_pins WHERE mirror=? AND resource=? AND digest=?', identity)
            db.execute('DELETE FROM mirror_readers WHERE mirror=? AND resource=? AND digest=?', identity)
        return {'decision': 'pinned' if op == 'pin' else 'unpinned'}

    if op in ('authorize_switch', 'authorize', 'grant_switch'):
        auth_id = command.get('auth_id') or command.get('id')
        mode = command.get('mode') or command.get('switch_mode')
        resources = command.get('resources')
        if resources is None and command.get('resource'):
            resources = [command['resource']]
        if mode == 'single':
            mode = 'independent'
        if mode not in ('independent', 'group') or not isinstance(resources, list) or not resources \
                or len(set(resources)) != len(resources):
            return {'decision': 'invalid_authorization'}
        targets = command.get('targets')
        if targets is None and command.get('target_digest'):
            targets = {resources[0]: command['target_digest']}
        targets = targets or {}
        if not isinstance(targets, dict) or any(r not in targets for r in resources):
            return {'decision': 'invalid_authorization_targets'}
        if one(db, 'SELECT 1 FROM mirror_authorizations WHERE mirror=? AND auth_id=?', (mid, auth_id)):
            return {'decision': 'authorization_conflict'}
        db.execute('''INSERT INTO mirror_authorizations
          (mirror,auth_id,mode,resources_json,targets_json,version_group,state,at)
          VALUES(?,?,?,?,?,?, 'active',?)''',
          (mid, auth_id, mode, json.dumps(resources), json.dumps(targets),
           command.get('version_group'), command.get('at')))
        return {'decision': 'switch_authorized', 'auth_id': auth_id, 'mode': mode,
                'resources': resources}

    if op in ('plan_migration', 'migration_plan', 'plan_switch'):
        plan_id = command.get('plan_id') or command['event_id']
        auth_id = command['auth_id']
        auth = one(db, 'SELECT * FROM mirror_authorizations WHERE mirror=? AND auth_id=?',
                   (mid, auth_id))
        if not auth:
            return {'decision': 'unknown_authorization'}
        resources = json.loads(auth['resources_json'])
        targets = json.loads(auth['targets_json'])
        old_digests = {}
        for resource in resources:
            view = one(db, 'SELECT digest FROM mirror_views WHERE mirror=? AND resource=?',
                       (mid, resource))
            if view:
                old_digests[resource] = view['digest']
            else:
                pin = one(db, 'SELECT digest FROM mirror_pins WHERE mirror=? AND resource=? ORDER BY rowid LIMIT 1',
                          (mid, resource))
                if not pin:
                    return {'decision': 'missing_old_visible_version', 'resource': resource}
                old_digests[resource] = pin['digest']
        source_rows = many(db, 'SELECT * FROM mirror_sources WHERE mirror=?', (mid,))
        sources = [dict(row) for row in source_rows]
        target_sizes = {digest: int(command.get('target_sizes', {}).get(digest, 0))
                        for digest in targets.values()}
        for src in sources:
            target_sizes[src['target_digest']] = src['target_bytes']
        pin_pairs = [(row['resource'], row['digest'])
                     for row in many(db, 'SELECT resource,digest FROM mirror_pins WHERE mirror=?', (mid,))]
        eligible = {r for r in resources if member_present(db, mirror['domain'], r)}
        found = search_migration(
            capacity=mirror['capacity'], layer_sizes=layers, old_digests=old_digests,
            target_digests=targets, target_sizes=target_sizes, sources=sources,
            mode=auth['mode'], pin_pairs=pin_pairs, eligible=eligible)
        selected = found['plans'][0] if found['plans'] else None
        if selected:
            for step in selected['steps']:
                step['node'] = mid
                if step.get('op') == 'publish_switch':
                    step['auth_id'] = auth_id
                step['event_id'] = f"{plan_id}-step-{step['order']}"
        decision = 'migration_plan' if selected else 'migration_impossible'
        db.execute('''INSERT INTO mirror_plans
          (mirror,plan_id,auth_id,mode,status,peak_bytes,network_bytes,selected_json,
           candidates_json,rejected_json)
          VALUES(?,?,?,?,?,?,?,?,?,?)
          ON CONFLICT(mirror,plan_id) DO UPDATE SET
            status=excluded.status, peak_bytes=excluded.peak_bytes,
            network_bytes=excluded.network_bytes, selected_json=excluded.selected_json,
            candidates_json=excluded.candidates_json, rejected_json=excluded.rejected_json''',
          (mid, plan_id, auth_id, auth['mode'], decision,
           selected['peak_bytes'] if selected else None,
           selected['network_bytes'] if selected else None,
           json.dumps(selected, sort_keys=True) if selected else None,
           json.dumps(found['plans'], sort_keys=True),
           json.dumps(found['rejected'], sort_keys=True)))
        result = {'decision': decision, 'plan_id': plan_id, 'auth_id': auth_id,
                  'mode': auth['mode'], 'rejected': found['rejected']}
        if selected:
            result.update({
                'feasible': True,
                'steps': selected['steps'],
                'source_choices': selected['source_choices'],
                'peak_bytes': selected['peak_bytes'],
                'network_bytes': selected['network_bytes'],
                'alternative_plans': max(0, len(found['plans']) - 1),
            })
        else:
            result.update({'feasible': False, 'reason': 'no_capacity_safe_path',
                           'capacity': mirror['capacity']})
        return result

    if op == 'pull_declaration':
        decl_id = command.get('declaration_id') or command.get('declaration')
        source_id = command['source_id']
        source = one(db, 'SELECT * FROM mirror_sources WHERE mirror=? AND source_id=?',
                     (mid, source_id))
        if not source:
            return {'decision': 'unknown_source'}
        decl = one(db, 'SELECT * FROM mirror_declarations WHERE mirror=? AND declaration_id=?',
                   (mid, decl_id))
        if decl and (decl['source_id'] != source_id or decl['target_digest'] != source['target_digest']):
            return {'decision': 'declaration_conflict'}
        if not decl:
            temp_digest = digest_bytes(source['payload']) if source['kind'] == 'delta' else None
            db.execute('''INSERT INTO mirror_declarations
              (mirror,declaration_id,resource,source_id,kind,target_digest,target_bytes,
               base_digest,temp_digest,temp_bytes,chunk_size,state,event_id)
              VALUES(?,?,?,?,?,?,?,?,?,?,?, 'started',?)''',
              (mid, decl_id, source['resource'], source_id, source['kind'],
               source['target_digest'], source['target_bytes'], source['base_digest'],
               temp_digest, source['temp_bytes'], source['chunk_size'], command['event_id']))
            decl = one(db, 'SELECT * FROM mirror_declarations WHERE mirror=? AND declaration_id=?',
                       (mid, decl_id))

        if decl['target_digest'] in layers:
            return {'decision': 'layer_already_verified', 'declaration_id': decl_id,
                    'digest': decl['target_digest'], **snapshot(db, mid)}
        if decl['kind'] == 'delta':
            base = one(db, 'SELECT data FROM mirror_blobs WHERE mirror=? AND digest=?',
                       (mid, decl['base_digest']))
            if decl['base_digest'] not in layers or not base:
                return {'decision': 'base_layer_unavailable',
                        'base_digest': decl['base_digest']}

        # Never trust a started marker for accounting: reconstruct current
        # allocation bytes from physically present shard rows first.
        _recover_declaration(db, mid, decl)

        role = 'target' if decl['kind'] == 'full' else 'delta'
        data = bytes(source['payload'])
        chunks = _chunk(data, decl['chunk_size'])
        max_new = command.get('max_new_shards', command.get('stop_after_shards'))
        max_new = int(max_new) if max_new is not None else None
        transferred = 0
        reused = 0
        new_count = 0
        blocked = None
        for ordinal, expected in enumerate(chunks):
            usable = _usable_shard(db, mid, decl_id, role, ordinal, expected=expected)
            if usable:
                reused += len(expected)
                continue
            old_shard = one(db, '''SELECT byte_count FROM mirror_shards
                                   WHERE mirror=? AND declaration_id=? AND role=? AND ordinal=?''',
                            (mid, decl_id, role, ordinal))
            old_bytes = old_shard['byte_count'] if old_shard else 0
            increment = max(0, len(expected) - old_bytes)
            before = used_bytes(db, mid)
            if before + increment > mirror['capacity']:
                blocked = {'decision': 'cache_full', 'would_write_bytes': increment,
                           **snapshot(db, mid), 'required_if_write': before + increment}
                break
            # Quota was checked before the simulated network boundary.
            chunk = _fetch_chunk(db, mid, expected)
            transferred += len(chunk)
            new_count += 1
            _write_shard(db, mid, command['event_id'], decl_id, role, ordinal, chunk)
            digest_for_alloc = decl['target_digest'] if role == 'target' else decl['temp_digest']
            _set_allocation_from_role(db, mid, decl, role, digest_for_alloc)
            refresh_peak(db, mid)
            if max_new is not None and new_count >= max_new:
                break

        physical = many(db, 'SELECT ordinal FROM mirror_shards WHERE mirror=? AND declaration_id=? AND role=?',
                        (mid, decl_id, role))
        complete = len(physical) == len(chunks) and sorted(r['ordinal'] for r in physical) == list(range(len(chunks)))
        if blocked:
            decision = blocked
            decision.update({'declaration_id': decl_id, 'transferred_bytes': transferred,
                             'reused_bytes': reused, 'network_bytes_this_call': transferred})
            return decision
        if not complete:
            state = 'pull_interrupted'
            db.execute('UPDATE mirror_declarations SET state=? WHERE mirror=? AND declaration_id=?',
                       (state, mid, decl_id))
            result = {'decision': 'pull_interrupted', 'declaration_id': decl_id,
                      'completed_shards': len(physical), 'total_shards': len(chunks),
                      'transferred_bytes': transferred, 'reused_bytes': reused,
                      'network_bytes_this_call': transferred}
            result.update(snapshot(db, mid))
            return result

        if decl['kind'] == 'full':
            state = 'pulled_unverified'
            decision = 'target_streamed_unverified'
        else:
            state = 'delta_ready'
            decision = 'delta_staged_unverified'
        db.execute('UPDATE mirror_declarations SET state=? WHERE mirror=? AND declaration_id=?',
                   (state, mid, decl_id))
        result = {'decision': decision, 'declaration_id': decl_id,
                  'transferred_bytes': transferred, 'reused_bytes': reused,
                  'network_bytes_this_call': transferred}
        result.update(refresh_peak(db, mid))
        return result

    if op == 'restore_declaration':
        decl_id = command.get('declaration_id') or command.get('declaration')
        decl = one(db, 'SELECT * FROM mirror_declarations WHERE mirror=? AND declaration_id=?',
                   (mid, decl_id))
        if not decl:
            return {'decision': 'unknown_declaration'}
        if decl['kind'] != 'delta':
            return {'decision': 'restore_not_needed'}
        patch = _assemble_role(db, mid, decl_id, 'delta')
        if patch is None or decl['temp_digest'] != digest_bytes(patch) or len(patch) != decl['temp_bytes']:
            return {'decision': 'delta_incomplete'}
        # Completion receipts are required to claim reusable progress.  The
        # assembled digest check protects integrity, while this check enforces
        # the durable receipt rule after a simulated restart.
        delta_rows = many(db, 'SELECT ordinal FROM mirror_shards WHERE mirror=? AND declaration_id=? AND role=?',
                          (mid, decl_id, 'delta'))
        if any(not _usable_shard(db, mid, decl_id, 'delta', row['ordinal']) for row in delta_rows):
            return {'decision': 'delta_receipt_incomplete'}
        if decl['base_digest'] not in layers:
            return {'decision': 'base_layer_unavailable', 'base_digest': decl['base_digest']}
        base_row = one(db, 'SELECT data FROM mirror_blobs WHERE mirror=? AND digest=?',
                       (mid, decl['base_digest']))
        if not base_row:
            return {'decision': 'base_blob_unavailable'}
        try:
            target = _apply_demo_patch(bytes(base_row['data']), patch)
        except ValueError as exc:
            return {'decision': 'invalid_delta', 'reason': str(exc)}
        if len(target) != decl['target_bytes']:
            return {'decision': 'length_mismatch', 'expected_bytes': decl['target_bytes'],
                    'actual_bytes': len(target)}
        chunks = _chunk(target, decl['chunk_size'])
        max_new = command.get('max_new_shards', command.get('stop_after_shards'))
        max_new = int(max_new) if max_new is not None else None
        written = 0
        reused = 0
        new_count = 0
        blocked = None
        for ordinal, expected in enumerate(chunks):
            if _usable_shard(db, mid, decl_id, 'target', ordinal, expected=expected):
                reused += len(expected)
                continue
            old_shard = one(db, '''SELECT byte_count FROM mirror_shards
                                   WHERE mirror=? AND declaration_id=? AND role='target' AND ordinal=?''',
                            (mid, decl_id, ordinal))
            old_bytes = old_shard['byte_count'] if old_shard else 0
            increment = max(0, len(expected) - old_bytes)
            before = used_bytes(db, mid)
            if before + increment > mirror['capacity']:
                blocked = {'decision': 'cache_full', **snapshot(db, mid)}
                break
            _write_shard(db, mid, command['event_id'], decl_id, 'target', ordinal, expected)
            written += len(expected)
            new_count += 1
            _set_allocation_from_role(db, mid, decl, 'target', decl['target_digest'])
            refresh_peak(db, mid)
            if max_new is not None and new_count >= max_new:
                break
        physical = many(db, "SELECT ordinal FROM mirror_shards WHERE mirror=? AND declaration_id=? AND role='target'",
                        (mid, decl_id))
        complete = len(physical) == len(chunks) and sorted(r['ordinal'] for r in physical) == list(range(len(chunks)))
        if blocked:
            blocked.update({'declaration_id': decl_id, 'written_bytes': written, 'reused_bytes': reused})
            return blocked
        if not complete:
            db.execute("UPDATE mirror_declarations SET state='restore_interrupted' WHERE mirror=? AND declaration_id=?",
                       (mid, decl_id))
            return {'decision': 'restore_interrupted', 'declaration_id': decl_id,
                    'written_bytes': written, 'reused_bytes': reused, **snapshot(db, mid)}
        db.execute("UPDATE mirror_declarations SET state='restored_unverified' WHERE mirror=? AND declaration_id=?",
                   (mid, decl_id))
        return {'decision': 'target_restored_unverified', 'declaration_id': decl_id,
                'written_bytes': written, 'reused_bytes': reused, **refresh_peak(db, mid)}

    if op == 'verify_declaration':
        decl_id = command.get('declaration_id') or command.get('declaration')
        decl = one(db, 'SELECT * FROM mirror_declarations WHERE mirror=? AND declaration_id=?',
                   (mid, decl_id))
        if not decl:
            return {'decision': 'unknown_declaration'}
        data = _assemble_role(db, mid, decl_id, 'target')
        if data is None:
            return {'decision': 'restore_incomplete'}
        if len(data) != decl['target_bytes']:
            db.execute("UPDATE mirror_declarations SET state='verification_failed' WHERE mirror=? AND declaration_id=?",
                       (mid, decl_id))
            return {'decision': 'length_mismatch', 'expected_bytes': decl['target_bytes'],
                    'actual_bytes': len(data)}
        actual_digest = digest_bytes(data)
        if actual_digest != decl['target_digest']:
            db.execute("UPDATE mirror_declarations SET state='verification_failed' WHERE mirror=? AND declaration_id=?",
                       (mid, decl_id))
            return {'decision': 'digest_mismatch', 'expected': decl['target_digest'],
                    'actual': actual_digest}
        if decl['target_digest'] in layers and layers[decl['target_digest']] != len(data):
            return {'decision': 'size_conflict'}
        if decl['target_digest'] not in layers:
            db.execute('INSERT INTO mirror_layers VALUES(?,?,?)',
                       (mid, decl['target_digest'], len(data)))
        db.execute('INSERT OR REPLACE INTO mirror_blobs(mirror,digest,data) VALUES(?,?,?)',
                   (mid, decl['target_digest'], data))
        db.execute('DELETE FROM mirror_allocations WHERE mirror=? AND declaration_id=?',
                   (mid, decl_id))
        db.execute('DELETE FROM mirror_shards WHERE mirror=? AND declaration_id=?', (mid, decl_id))
        db.execute('DELETE FROM mirror_receipts WHERE mirror=? AND declaration_id=?', (mid, decl_id))
        db.execute("UPDATE mirror_declarations SET state='verified' WHERE mirror=? AND declaration_id=?",
                   (mid, decl_id))
        result = {'decision': 'layer_verified', 'declaration_id': decl_id,
                  'digest': decl['target_digest'], 'readable': True}
        result.update(refresh_peak(db, mid))
        return result

    if op == 'recover_migration':
        declarations = many(db, 'SELECT * FROM mirror_declarations WHERE mirror=? ORDER BY declaration_id',
                            (mid,))
        report = []
        for decl in declarations:
            reusable = _recover_declaration(db, mid, decl)
            report.append({
                'declaration_id': decl['declaration_id'],
                'resource': decl['resource'],
                'state': decl['state'],
                'target_digest': decl['target_digest'],
                'started_record_present': True,
                'readable': decl['target_digest'] in readable_digests(db, mid),
                'reusable_receipted_bytes': reusable,
            })
        result = {'decision': 'recovery_reconciled',
                  'readable_layers': readable_digests(db, mid),
                  'pinned_digests': sorted({r['digest'] for r in many(
                      db, 'SELECT DISTINCT digest FROM mirror_pins WHERE mirror=?', (mid,))}),
                  'declarations': report}
        result.update(refresh_peak(db, mid))
        return result

    if op == 'offline_fault':
        # Deterministic fault injection for offline fixtures.  It models losing
        # a durable receipt or a shard after a simulated crash; it is not a
        # registry or production storage operation.
        decl_id = command.get('declaration_id') or command.get('declaration')
        role = command.get('role', 'delta')
        ordinal = int(command.get('ordinal', 0))
        fault = command.get('fault', 'lose_receipt')
        shard = one(db, '''SELECT * FROM mirror_shards
                           WHERE mirror=? AND declaration_id=? AND role=? AND ordinal=?''',
                    (mid, decl_id, role, ordinal))
        if not shard:
            return {'decision': 'shard_absent'}
        if fault == 'lose_receipt':
            db.execute('UPDATE mirror_shards SET receipt_id=NULL WHERE mirror=? AND declaration_id=? AND role=? AND ordinal=?',
                       (mid, decl_id, role, ordinal))
            if shard['receipt_id']:
                db.execute('DELETE FROM mirror_receipts WHERE receipt_id=?', (shard['receipt_id'],))
        elif fault == 'lose_shard':
            db.execute('DELETE FROM mirror_shards WHERE mirror=? AND declaration_id=? AND role=? AND ordinal=?',
                       (mid, decl_id, role, ordinal))
        else:
            return {'decision': 'unknown_fault'}
        return {'decision': 'offline_fault_applied', 'fault': fault,
                'declaration_id': decl_id, 'role': role, 'ordinal': ordinal}

    if op in ('publish_switch', 'commit_switch', 'switch'):
        auth_id = command['auth_id']
        auth = one(db, 'SELECT * FROM mirror_authorizations WHERE mirror=? AND auth_id=?',
                   (mid, auth_id))
        if not auth:
            return {'decision': 'unknown_authorization'}
        resources = json.loads(auth['resources_json'])
        targets = json.loads(auth['targets_json'])
        before = visible_versions(db, mid)
        readable = readable_digests(db, mid)
        point_id = command.get('point_id') or command['event_id']
        at = command.get('at', auth['at'])

        if auth['mode'] == 'group':
            wanted_resource = command.get('resource')
            if wanted_resource is not None:
                return {'decision': 'group_switch_barrier',
                        'reason': 'group_authorization_does_not_permit_early_resource_switch',
                        'authorization_id': auth_id, 'resource': wanted_resource,
                        'visible': before}
            missing = [r for r in resources if targets[r] not in readable]
            if missing:
                return {'decision': 'group_not_ready', 'missing_resources': missing,
                        'visible': before}
            revoked = [r for r in resources if not member_present(db, mirror['domain'], r)]
            if revoked:
                return {'decision': 'new_version_ineligible', 'revoked_resources': revoked,
                        'visible': before}
            after = dict(before)
            for r in resources:
                db.execute('''INSERT INTO mirror_views(mirror,resource,digest,state,updated_event)
                              VALUES(?,?,?, 'published', ?)
                              ON CONFLICT(mirror,resource) DO UPDATE SET
                                digest=excluded.digest,state='published',updated_event=excluded.updated_event''',
                           (mid, r, targets[r], command['event_id']))
                after[r] = targets[r]
            db.execute('''INSERT INTO mirror_switch_points
              (point_id,mirror,auth_id,mode,resources_json,before_json,after_json,event_id,at)
              VALUES(?,?,?,?,?,?,?,?,?)''',
              (point_id, mid, auth_id, 'group', json.dumps(resources), json.dumps(before, sort_keys=True),
               json.dumps(after, sort_keys=True), command['event_id'], at))
            return {'decision': 'group_switched', 'point_id': point_id, 'auth_id': auth_id,
                    'resources': resources, 'before': before, 'after': after,
                    'visible': visible_versions(db, mid)}

        resource = command.get('resource')
        if resource not in resources:
            return {'decision': 'resource_not_authorized'}
        target = targets[resource]
        if target not in readable:
            return {'decision': 'target_not_readable', 'resource': resource,
                    'visible': before}
        if not member_present(db, mirror['domain'], resource):
            return {'decision': 'new_version_ineligible', 'resource': resource,
                    'visible': before}
        db.execute('''INSERT INTO mirror_views(mirror,resource,digest,state,updated_event)
                      VALUES(?,?,?, 'published', ?)
                      ON CONFLICT(mirror,resource) DO UPDATE SET
                        digest=excluded.digest,state='published',updated_event=excluded.updated_event''',
                   (mid, resource, target, command['event_id']))
        after = visible_versions(db, mid)
        db.execute('''INSERT INTO mirror_switch_points
          (point_id,mirror,auth_id,mode,resources_json,before_json,after_json,event_id,at)
          VALUES(?,?,?,?,?,?,?,?,?)''',
          (point_id, mid, auth_id, 'independent', json.dumps([resource]),
           json.dumps(before, sort_keys=True), json.dumps(after, sort_keys=True),
           command['event_id'], at))
        return {'decision': 'resource_switched', 'point_id': point_id, 'auth_id': auth_id,
                'resource': resource, 'before': before, 'after': after, 'visible': after}

    if op == 'evict':
        digest = command['digest']
        if digest not in layers:
            return {'decision': 'eviction_denied', 'reason': 'layer_absent'}
        if one(db, 'SELECT 1 FROM mirror_pins WHERE mirror=? AND digest=?', (mid, digest)):
            return {'decision': 'eviction_denied', 'reason': 'pinned'}
        if one(db, '''SELECT 1 FROM mirror_declarations
                      WHERE mirror=? AND base_digest=? AND state NOT IN ('verified') LIMIT 1''',
               (mid, digest)):
            return {'decision': 'eviction_denied', 'reason': 'delta_base_in_use'}
        db.execute('DELETE FROM mirror_layers WHERE mirror=? AND digest=?', (mid, digest))
        db.execute('DELETE FROM mirror_blobs WHERE mirror=? AND digest=?', (mid, digest))
        return {'decision': 'evicted', 'digest': digest, 'reclaimed': layers[digest],
                **snapshot(db, mid)}

    if op == 'usage_snapshot':
        return {'decision': 'usage_snapshot', **snapshot(db, mid)}

    if op == 'visible_snapshot':
        return {'decision': 'visible_snapshot', 'visible': visible_versions(db, mid)}

    return {'decision': 'unknown_operation'}


def run(db, command):
    return act(db, 'mirror', command, handle)


# Descriptive aliases for callers that prefer function-style planning imports.
find_migration_path = search_migration
plan_migration_path = search_migration


class MigrationPlanner:
    """Small object-style adapter around :func:`search_migration`."""

    search = staticmethod(search_migration)
    find = staticmethod(search_migration)

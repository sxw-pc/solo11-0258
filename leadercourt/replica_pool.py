"""离线演练：机房保底/批次扩容的实际副本受理、服务探测与归还。

旧副本池（``LegacyPool``）是单独持久化的本地设备，只暴露三个物理接口：

* ``add()``        —— 逐个增加一个副本，**先落盘再回复**，回复可以丢失；
* ``release()``    —— 接受“释放最近分配副本”的指令，设备本身只能 LIFO 弹出，
                       指令在设备侧排队，控制器掉电后复机时才真正执行；
* ``serving()``    —— 读取当前实际服务总数。

设备不认任何业务请求号，也不能并入控制器 SQLite 事务。因此控制器侧
（``ReplicaService``）必须自己持久化“某份副本确由本方借入”的归属证据：
派发记录 + 服务探测的数量跃迁。仅凭“它是最近出现的”或只看总数都不能归还。

控制器的所有业务事实仍走 ``store.act`` 同一受理路径（事件幂等、可重放）；
与设备的物理交互发生在事务之外，探测结果再作为事件负载写回——重放时只重放
本地约束，不会二次触碰设备。
"""
import json
import os
import tempfile

from .store import act, one, many

# 设备/控制器都可能处于的隔离态：证据不足时宁可待核，也不动机房服务。
QUARANTINED = 'quarantined'

# 归属请求的生命周期。
#   requested          已受理、已（可能）派发，尚无外端证据
#   evidenced          探测到数量跃迁，该 req_id 确有一份实际副本
#   confirmed          真实 applied 回执也到了（业务可消费的最终态之一）
#   release_pending    归还指令已被设备受理但尚未观测到弹出
#   released           探测确认弹出完成
#   failed             真实 failed 回执
#   quarantined        归属无法证明，冻结
EVIDENCED_STATES = ('evidenced', 'confirmed', 'release_pending')


# --------------------------------------------------------------------------
# 旧副本池：独立持久化的本地设备，接口不可扩展
# --------------------------------------------------------------------------
class LegacyPool:
    """模拟旧副本池设备。

    设备内部只维护一个序号栈（LIFO）和一个待释放队列。它没有任何业务语义：
    不知道副本属于批次还是机房保底，也不知道请求号。
    """

    def __init__(self, path, baseline=0):
        self.path = path
        if os.path.exists(path):
            with open(path, encoding='utf8') as fh:
                snap = json.load(fh)
            self._stack = list(snap['stack'])
            self._pending = list(snap['pending'])
            self._lost = bool(snap.get('lost_reply'))
        else:
            # 固定演练起始：机房基线两份，作为设备既有事实播种。
            self._stack = [-(i + 1) for i in range(baseline)]
            self._pending = []
            self._lost = False
            self._flush()

    # ---- 仅有的三个接口 ------------------------------------------------
    def add(self):
        """逐个增加一份副本。落盘后允许丢弃成功回复。"""
        ordinal = (max([0] + [n for n in self._stack if n > 0]) + 1)
        self._stack.append(ordinal)
        self._flush()
        if self._lost:
            # 设备已实际增加，但成功回复在到达控制器前丢失。
            self._lost = False
            self._flush()
            return None
        return ordinal

    def release(self):
        """请求释放最近分配的副本：只排队，真正弹出可能发生在复机之后。"""
        self._pending.append(True)
        self._flush()

    def serving(self):
        """读当前实际服务总数。"""
        return len(self._stack)

    # ---- 演练用的设备侧故障注入/复机，不是业务接口 ----------------------
    def drop_next_reply(self):
        """让下一次 add 的成功回复丢失（增加已经落盘）。"""
        self._lost = True
        self._flush()

    def restart(self):
        """设备/控制器掉电后复机：执行所有排队中的旧释放。"""
        popped = []
        while self._pending and self._stack:
            popped.append(self._stack.pop())
            self._pending.pop(0)
        self._flush()
        return popped

    def _flush(self):
        d = os.path.dirname(self.path) or '.'
        fd, tmp = tempfile.mkstemp(dir=d, suffix='.tmp')
        with os.fdopen(fd, 'w', encoding='utf8') as fh:
            json.dump({'stack': self._stack, 'pending': self._pending,
                       'lost_reply': self._lost}, fh)
        os.replace(tmp, self.path)


# --------------------------------------------------------------------------
# 纯函数：把一次探测与在途请求做归属对账
# --------------------------------------------------------------------------
def _live_stack(db, pool_id):
    """按控制器自己的归属证据重建该池当前的逻辑栈。

    基线种子由 ``replica_pools.baseline`` 覆盖；这里重建的是所有“确由
    本方借入/追加且仍在服务”的请求（含派发时记录的设备序号），按派发
    顺序排列。释放安全判断完全基于这份控制器自有证据，不看设备标签。
    """
    return many(db,
        "SELECT rowid rid,req_id,device_ordinal,state FROM replica_requests "
        "WHERE pool_id=? AND state IN ('evidenced','confirmed','release_pending') "
        'ORDER BY rowid', (pool_id,))


def _correlate(db, pool_id, serving, at, obs_id, note, witness, ordinal=None):
    """把 ``serving`` 这份现场事实写回，并推进在途请求状态。

    归属证据规则：
    * 增加的归因只接受 ``witness='transition'`` —— 控制器在同一任期内
      亲自派发 add、随后亲自探测到数量跃迁。冷恢复后的首个观测
      （``witness='recovery'``）看到的多余副本无法证明归属，只能待核：
      总数相同、中央影像相同的两个世界可能有完全不同的物理真相；
    * 释放的结算依靠控制器持久化的归属证据：重建逻辑栈，确认 LIFO 弹出的
      栈顶正是该 req_id 借入的那一份；若其上方存在后补的外来副本（例如
      新补的机房保底），立即隔离，绝不让迟到旧释放误杀保底；
    * 机房保底池实测数低于已登记基线时立即隔离，保住读请求最小服务。
    """
    pool = one(db, 'SELECT * FROM replica_pools WHERE pool_id=?', (pool_id,))
    db.execute('INSERT INTO replica_observations VALUES(?,?,?,?,?,?)',
               (obs_id, pool_id, serving, at, None, note))
    if pool['state'] == QUARANTINED:
        return {'decision': 'pool_quarantined', 'serving': serving}

    prior = one(db,
        'SELECT serving FROM replica_observations WHERE pool_id=? AND obs_id!=? '
        'ORDER BY rowid DESC LIMIT 1', (pool_id, obs_id))
    previous = prior['serving'] if prior else pool['baseline']
    delta = serving - previous

    # 1) 先结算“已受理、复机后才执行”的旧释放。
    pend = one(db,
        "SELECT rowid rid,* FROM replica_requests WHERE pool_id=? AND "
        "state='release_pending' ORDER BY rowid LIMIT 1", (pool_id,))
    if pend and delta < 0:
        live = _live_stack(db, pool_id)
        top = live[-1] if live else None
        # LIFO 安全的唯一正解：弹出前逻辑栈顶必须正是这个待释放请求。
        # * rowid 不符 → 栈顶是后补的外来副本（例如新补的机房保底），
        #   迟到旧释放会误杀它，立即隔离；
        # * 序号双可知且不一致 → 同样证明物理弹出的不是本请求借入的那份；
        # * 回复丢失导致序号未知时，以控制器自己的逻辑栈顺序为准，绝不
        #   按“最近出现”从旧池里任选一份释放。
        top_is_pending = bool(top and top['rid'] == pend['rid'])
        ordinal_mismatch = (
            pend['device_ordinal'] is not None and top is not None
            and top['device_ordinal'] is not None
            and top['device_ordinal'] != pend['device_ordinal'])
        if not top_is_pending or ordinal_mismatch:
            db.execute("UPDATE replica_requests SET state='quarantined',note=? "
                       'WHERE req_id=?',
                       ('late_release_hit_foreign_replica', pend['req_id']))
            db.execute("UPDATE replica_pools SET state='quarantined' WHERE pool_id=?",
                       (pool_id,))
            return {'decision': 'release_attribution_quarantined', 'serving': serving}
        db.execute("UPDATE replica_requests SET state='released' WHERE req_id=?",
                   (pend['req_id'],))
        delta += 1  # 同一观测只结算一个在途变更（串行化保证）
    elif pend and delta > 0:
        # 释放还没生效反而多出副本：归属不明，隔离待核。
        db.execute("UPDATE replica_pools SET state='quarantined' WHERE pool_id=?",
                   (pool_id,))
        return {'decision': 'pool_quarantined', 'serving': serving}

    # 2) 再结算待证实的增加——只有同任期目击的跃迁才能归因。
    add = one(db,
        "SELECT rowid rid,* FROM replica_requests WHERE pool_id=? AND state='requested' "
        'ORDER BY rowid LIMIT 1', (pool_id,))
    if add and delta > 0 and witness == 'transition':
        # 设备序号只在成功回复时可知；回复丢失时留空，数量跃迁本身
        # 仍是“确有实际增加”的外端证据。
        db.execute("UPDATE replica_requests SET state='evidenced',device_ordinal=? "
                   'WHERE req_id=?', (ordinal, add['req_id']))
        if add['kind'] == 'floor':
            # 保底许可长期追加：基线随之抬升，此后该池必须保住新基线。
            db.execute('UPDATE replica_pools SET baseline=? WHERE pool_id=?',
                       (serving, pool_id))
        delta -= 1
    elif add and delta > 0:
        # 冷恢复看到的数量增加不能归因：保持 requested，等待真证据。
        db.execute("UPDATE replica_requests SET note='unattributed_recovery_surplus' "
                   'WHERE req_id=?', (add['req_id'],))

    # 3) 机房基线守卫：任何时候实测低于基线，立刻冻结全部变更。
    if serving < pool['baseline'] and pool['scope'] in ('floor', 'mixed'):
        db.execute("UPDATE replica_pools SET state='quarantined' WHERE pool_id=?",
                   (pool_id,))
        return {'decision': 'floor_baseline_breached', 'serving': serving}
    return {'decision': 'observed', 'serving': serving,
            'delta': serving - previous,
            'attributed': bool(add and witness == 'transition'
                               and serving - previous > 0)}


def _batch_usable(db, batch_id):
    """对业务已公布的批次配额：实际可服务的可消费副本数。

    只有“确由批次借入（有同任期跃迁证据）、当前仍在服务、池未隔离”的副本
    才算数；未确证的 requested、已归还的、隔离的都不能凑配额。
    """
    return many(db,
        "SELECT r.* FROM replica_requests r JOIN replica_pools p "
        'ON p.pool_id=r.pool_id JOIN replica_batches b ON b.batch_id=r.batch_id '
        "WHERE r.batch_id=? AND r.kind='batch' AND p.state!='quarantined' "
        "AND r.state IN ('evidenced','confirmed')", (batch_id,))


# --------------------------------------------------------------------------
# 控制器侧：同一受理路径上的新入口（隔离保存自己的归属证据）
# --------------------------------------------------------------------------
def handle(db, x):
    op = x['op']

    if op == 'register_pool':
        if one(db, 'SELECT 1 FROM replica_pools WHERE pool_id=?', (x['pool_id'],)):
            return {'decision': 'pool_exists'}
        if x['scope'] not in ('batch', 'floor', 'mixed'):
            return {'decision': 'pool_denied'}
        db.execute('INSERT INTO replica_pools VALUES(?,?,?,?)',
                   (x['pool_id'], x['scope'], x['baseline'], 'active'))
        return {'decision': 'pool_registered'}

    if op == 'publish_batch':
        if one(db, 'SELECT 1 FROM replica_batches WHERE batch_id=?', (x['batch_id'],)):
            return {'decision': 'batch_exists'}
        if x['quota'] <= 0:
            return {'decision': 'batch_denied'}
        db.execute('INSERT INTO replica_batches VALUES(?,?,?)',
                   (x['batch_id'], x['quota'], 'open'))
        return {'decision': 'batch_published'}

    if op == 'allocate':
        # 与既有 action_steps 队列完全隔离：新表、新事件，不给旧动作补标签。
        if one(db, 'SELECT 1 FROM replica_requests WHERE req_id=?', (x['req_id'],)):
            return {'decision': 'request_exists'}
        pool = one(db, 'SELECT * FROM replica_pools WHERE pool_id=?', (x['pool_id'],))
        batch = one(db, 'SELECT * FROM replica_batches WHERE batch_id=?',
                    (x['batch_id'],)) if x.get('batch_id') else None
        if not pool or pool['state'] == QUARANTINED:
            return {'decision': 'pool_denied'}
        if x['kind'] == 'batch' and (not batch or batch['state'] != 'open'):
            return {'decision': 'batch_not_open'}
        if x['kind'] not in ('batch', 'floor'):
            return {'decision': 'request_denied'}
        # 串行化围栏：同一池有在途变更时不再派发，保证探测跃迁归属唯一。
        if one(db, "SELECT 1 FROM replica_requests WHERE pool_id=? AND state IN "
               "('requested','release_pending')", (x['pool_id'],)):
            return {'decision': 'pool_busy'}
        db.execute('INSERT INTO replica_requests VALUES(?,?,?,?,?,?,?,?,?,?)',
                   (x['req_id'], x['pool_id'], x['party'], x['kind'],
                    x.get('batch_id'), x.get('step_id'), 'requested',
                    None, None, None))
        return {'decision': 'allocation_accepted'}

    if op == 'observe':
        pool = one(db, 'SELECT * FROM replica_pools WHERE pool_id=?', (x['pool_id'],))
        if not pool:
            return {'decision': 'pool_denied'}
        if one(db, 'SELECT 1 FROM replica_observations WHERE obs_id=?', (x['obs_id'],)):
            return {'decision': 'observation_exists'}
        witness = x.get('witness', 'transition')
        if witness not in ('transition', 'recovery'):
            return {'decision': 'observation_denied'}
        return _correlate(db, x['pool_id'], x['serving'], x['at'],
                          x['obs_id'], x.get('note'), witness,
                          x.get('device_ordinal'))

    if op == 'floor_attest':
        # 有现场证据时按确定的实际操作调整混合池：把一份已实测存在的
        # 副本认定为机房长期保底（基线 +1），并作废从未作用的旧借入。
        pool = one(db, 'SELECT * FROM replica_pools WHERE pool_id=?', (x['pool_id'],))
        latest = one(db, 'SELECT serving FROM replica_observations WHERE pool_id=? '
                     'ORDER BY rowid DESC LIMIT 1', (x['pool_id'],))
        if not pool or not latest:
            return {'decision': 'attest_denied'}
        new_baseline = pool['baseline'] + 1
        if latest['serving'] < new_baseline:
            return {'decision': 'attest_denied'}
        db.execute('UPDATE replica_pools SET baseline=? WHERE pool_id=?',
                   (new_baseline, x['pool_id']))
        if x.get('void_req'):
            req = one(db, 'SELECT * FROM replica_requests WHERE req_id=?',
                      (x['void_req'],))
            if req and req['state'] == 'requested':
                db.execute("UPDATE replica_requests SET state='quarantined',"
                           "note='superseded_by_floor_attest' WHERE req_id=?",
                           (x['void_req'],))
        return {'decision': 'floor_attested', 'baseline': new_baseline,
                'serving': latest['serving']}

    if op == 'release':
        req = one(db, 'SELECT * FROM replica_requests WHERE req_id=?', (x['req_id'],))
        pool = one(db, 'SELECT * FROM replica_pools WHERE pool_id=?',
                   (req['pool_id'],)) if req else None
        if not req or not pool or pool['state'] == QUARANTINED:
            return {'decision': 'release_denied'}
        # 可归还副本必须确由该方借入：有外端证据且请求方匹配，
        # 不能凭“最近出现”或只看总数判断。
        if req['party'] != x['party'] or req['state'] not in EVIDENCED_STATES:
            return {'decision': 'release_attribution_unproven'}
        if one(db, "SELECT 1 FROM replica_requests WHERE pool_id=? AND state="
               "'release_pending'", (req['pool_id'],)):
            return {'decision': 'pool_busy'}
        db.execute("UPDATE replica_requests SET state='release_pending' WHERE req_id=?",
                   (x['req_id'],))
        return {'decision': 'release_accepted'}

    if op == 'void':
        # 复机后证实派发从未作用（总数没涨），把请求作废而不是假定无副作用。
        req = one(db, 'SELECT * FROM replica_requests WHERE req_id=?', (x['req_id'],))
        if not req or req['state'] != 'requested':
            return {'decision': 'void_denied'}
        db.execute("UPDATE replica_requests SET state='quarantined',note='never_took_effect' "
                   'WHERE req_id=?', (x['req_id'],))
        return {'decision': 'void_quarantined'}

    if op == 'close_batch':
        batch = one(db, 'SELECT * FROM replica_batches WHERE batch_id=?',
                    (x['batch_id'],))
        if not batch or batch['state'] != 'open':
            return {'decision': 'batch_denied'}
        if one(db, "SELECT 1 FROM replica_requests WHERE batch_id=? AND state IN "
               "('requested','release_pending')", (x['batch_id'],)):
            return {'decision': 'batch_has_pending_work'}
        db.execute("UPDATE replica_batches SET state='closed' WHERE batch_id=?",
                   (x['batch_id'],))
        usable = _batch_usable(db, x['batch_id'])
        # 关停时刻仍可消费的批次副本必须为零：借入全部归还或作废。
        # 配额是否在运行期实际兑现，由 quota_status 在当时判定。
        return {'decision': 'batch_closed',
                'honored': len(usable) == 0,
                'residual_usable': len(usable)}

    if op == 'reconcile':
        # 复机对账：纯本地重放约束，不触碰设备，只给出待核结论。
        pool = one(db, 'SELECT * FROM replica_pools WHERE pool_id=?', (x['pool_id'],))
        if not pool:
            return {'decision': 'pool_denied'}
        latest = one(db, 'SELECT serving FROM replica_observations WHERE pool_id=? '
                     'ORDER BY rowid DESC LIMIT 1', (x['pool_id'],))
        serving = latest['serving'] if latest else pool['baseline']
        outstanding = many(db,
            "SELECT req_id,state,kind,device_ordinal FROM replica_requests "
            'WHERE pool_id=? AND state IN ('
            "'requested','release_pending','evidenced')", (x['pool_id'],))
        floor_ok = serving >= pool['baseline']
        return {'decision': 'reconciled', 'pool_id': x['pool_id'],
                'serving': serving, 'baseline': pool['baseline'],
                'floor_safe': floor_ok,
                'pool_state': pool['state'], 'outstanding': outstanding}

    if op == 'quota_status':
        batch = one(db, 'SELECT * FROM replica_batches WHERE batch_id=?',
                    (x['batch_id'],))
        if not batch:
            return {'decision': 'batch_denied'}
        usable = _batch_usable(db, x['batch_id'])
        return {'decision': 'quota_status', 'batch_id': x['batch_id'],
                'quota': batch['quota'], 'usable': len(usable),
                'honored': len(usable) >= batch['quota'],
                'batch_state': batch['state']}

    return {'decision': 'unknown_operation'}


def run(db, x):
    return act(db, 'replica', x, handle)


def _next_query_seq(db):
    """只读查询的本地单调序号：同一查询在状态变化后必须能读到新结果。"""
    row = one(db, "SELECT COALESCE(MAX(seq),0)+1 AS n FROM events "
                  "WHERE subsystem='replica'")
    return row['n']


# --------------------------------------------------------------------------
# 服务编排层：设备操作在 SQLite 事务之外执行，事实再经同一受理路径落账
# --------------------------------------------------------------------------
class ReplicaService:
    """控制器进程内的编排器。

    每个方法都是“本地受理（事务、幂等）→ 设备物理动作（事务外）→
    探测事实回写（事务、幂等）”。重放 ``events`` 时只走本地路径，
    设备文件不会被二次操作。
    """

    def __init__(self, db, devices):
        self.db = db
        self.devices = dict(devices)

    # -- 基础受理 --------------------------------------------------------
    def register_pool(self, pool_id, scope, baseline, event_id=None):
        return run(self.db, {'op': 'register_pool',
                             'event_id': event_id or ('reg:' + pool_id),
                             'pool_id': pool_id, 'scope': scope,
                             'baseline': baseline})

    def publish_batch(self, batch_id, quota, event_id=None):
        return run(self.db, {'op': 'publish_batch',
                             'event_id': event_id or ('pub:' + batch_id),
                             'batch_id': batch_id, 'quota': quota})

    # -- 实际增加 --------------------------------------------------------
    def allocate(self, event_id, req_id, pool_id, party, kind, batch_id=None,
                 step_id=None):
        accepted = run(self.db, {'op': 'allocate', 'event_id': event_id,
                                 'req_id': req_id, 'pool_id': pool_id,
                                 'party': party, 'kind': kind,
                                 'batch_id': batch_id, 'step_id': step_id})
        if accepted['decision'] != 'allocation_accepted':
            return accepted
        device = self.devices[pool_id]
        reply = device.add()  # 可能返回 None：已实际增加，回复丢失
        return self._probe(event_id + ':obs', pool_id,
                           note='add_reply_lost' if reply is None else 'add_replied',
                           witness='transition', ordinal=reply)

    # -- 服务探测 --------------------------------------------------------
    def probe(self, event_id, pool_id, at, note='probe', witness='transition'):
        return self._probe(event_id, pool_id, at, note, witness)

    def _probe(self, event_id, pool_id, at=0, note='probe',
               witness='transition', ordinal=None):
        serving = self.devices[pool_id].serving()
        return run(self.db, {'op': 'observe', 'event_id': event_id,
                             'obs_id': event_id, 'pool_id': pool_id,
                             'serving': serving, 'at': at, 'note': note,
                             'witness': witness, 'device_ordinal': ordinal})

    # -- 实际归还（LIFO 设备 + 归属证据） --------------------------------
    def release(self, event_id, req_id, party, at=0):
        accepted = run(self.db, {'op': 'release', 'event_id': event_id,
                                 'req_id': req_id, 'party': party})
        if accepted['decision'] != 'release_accepted':
            return accepted
        # 设备只认“释放最近分配的”，不认请求号；归属安全由控制器证据保证：
        # 能走到这里说明该 req_id 有实测跃迁证据且当前无其他在途变更。
        self.devices[one(self.db, 'SELECT pool_id FROM replica_requests '
                                  'WHERE req_id=?', (req_id,))['pool_id']].release()
        return accepted

    def pump_device(self, event_id, pool_id, at=0):
        """复机：设备执行排队的旧释放，随后立即探测对账。

        复机探测标记为 recovery witness：它只结算已登记的释放，绝不会把
        看到的多余副本归因给一个未经同任期跃迁证实的借入。
        """
        popped = self.devices[pool_id].restart()
        return self._probe(event_id, pool_id, at,
                           note='restart_popped:%s' % ','.join(map(str, popped)),
                           witness='recovery')

    def recovery_probe(self, event_id, pool_id, at=0):
        """冷恢复后的只读探测：不归因任何增加，只暴露待核项。"""
        return self._probe(event_id, pool_id, at, 'recovery_probe',
                           witness='recovery')

    # -- 复机后作废未作用的派发 ------------------------------------------
    def void(self, event_id, req_id):
        return run(self.db, {'op': 'void', 'event_id': event_id, 'req_id': req_id})

    def floor_attest(self, event_id, pool_id, void_req=None):
        return run(self.db, {'op': 'floor_attest', 'event_id': event_id,
                             'pool_id': pool_id, 'void_req': void_req})

    def close_batch(self, event_id, batch_id):
        return run(self.db, {'op': 'close_batch', 'event_id': event_id,
                             'batch_id': batch_id})

    def reconcile(self, pool_id, event_id=None):
        return run(self.db, {'op': 'reconcile',
                             'event_id': event_id or ('recon:' + pool_id + ':' +
                                                      str(_next_query_seq(self.db))),
                             'pool_id': pool_id})

    def quota_status(self, batch_id, event_id=None):
        # 只读查询：每次调用使用唯一事件号，避免被幂等缓存钉在旧状态上。
        return run(self.db, {'op': 'quota_status',
                             'event_id': event_id or ('quota:' + batch_id + ':' +
                                                      str(_next_query_seq(self.db))),
                             'batch_id': batch_id})


# --------------------------------------------------------------------------
# 与 takeover 的接线：真实回执只对“确有外端证据”的借入生效
# --------------------------------------------------------------------------
def attach_receipt(db, receipt):
    """takeover 收到真实回执后的副本侧处理。

    * 回执关联的借入若已有实测证据 → confirmed，业务可消费；
    * 回执先到、证据未到 → 仅登记 receipt_id，状态保持 requested，
      后续探测跃迁时仍按证据确认（回执尚未到不能假定没有实际增加，
      反过来，没有外端证据也不能凭回执虚构副本）；
    * 批次已关停后迟到的 applied → 隔离，旧确认不能为该批次重建可消费副本。
    """
    req = one(db, 'SELECT * FROM replica_requests WHERE step_id=?',
              (receipt['step'],))
    if not req:
        return None
    batch = one(db, 'SELECT * FROM replica_batches WHERE batch_id=?',
                (req['batch_id'],)) if req['batch_id'] else None
    db.execute('UPDATE replica_requests SET receipt_id=? WHERE req_id=?',
               (receipt['id'], req['req_id']))
    if receipt['effect'] == 'failed':
        db.execute("UPDATE replica_requests SET state='failed' WHERE req_id=? "
                   "AND state='requested'", (req['req_id'],))
        return {'decision': 'receipt_failed_recorded'}
    # applied
    if batch and batch['state'] == 'closed':
        db.execute("UPDATE replica_requests SET state='quarantined',note='late_receipt_after_close' "
                   'WHERE req_id=?', (req['req_id'],))
        return {'decision': 'late_receipt_quarantined'}
    if req['state'] == 'evidenced':
        db.execute("UPDATE replica_requests SET state='confirmed' WHERE req_id=?",
                   (req['req_id'],))
        return {'decision': 'receipt_confirmed'}
    return {'decision': 'receipt_parked_pending_evidence'}


def inherit_proven(db, step_id):
    """takeover inherit 模式的副本侧证据检查。"""
    req = one(db, 'SELECT * FROM replica_requests WHERE step_id=?', (step_id,))
    if not req:
        return True
    return req['state'] in EVIDENCED_STATES or req['state'] == 'released'


def compensation_proven(db, step_id, compensation_receipt):
    """takeover compensate 模式：归还必须有外端真实证据。"""
    req = one(db, 'SELECT * FROM replica_requests WHERE step_id=?', (step_id,))
    if not req:
        return True
    if not compensation_receipt:
        return False
    return req['state'] == 'released'

"""离线演练验证：实际副本受理、服务探测与安全归还。

场景覆盖：
1. 前置回执未到 predecessor_unconfirmed，真实 applied 后才可下发（受理路径复现）；
2. 旧池设备只有 add / LIFO release / serving 三个接口，回复可丢、释放可延迟；
3. 路线 A（独立池实扩两份批次专用）与路线 B（保底长期追加一份 + 借一份）；
4. 双恢复世界：中央影像一致、总数都是 3，但物理归属不同，冷探测不得臆断；
5. 迟到旧释放在复机后执行，不能命中新补的机房保底；
6. 无证据不能归还、不能继承、不能兑现配额；旧确认不能为已关停批次重建副本；
7. 全部副本事件可在全新内存库重放，只重放本地约束、不触碰设备。
"""
import hashlib
import json
import shutil
import tempfile
import unittest
from pathlib import Path

from leadercourt import lease, plan, takeover
from leadercourt.replica_pool import (
    LegacyPool, ReplicaService, run as replica_run,
)
from leadercourt.store import connect, one, replay

ROOT = Path(__file__).resolve().parents[1]
BASELINE = 2  # 固定演练开始时的机房基线副本数


def fixture(db, name, module):
    mods = {'lease': lease, 'plan': plan, 'takeover': takeover}
    return [mods[x.get('subsystem', module)].run(db, x)
            for x in json.loads((ROOT / 'fixtures' / name).read_text(encoding='utf8'))]


class ReplicaDrill(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.db_path = self.root / 'controller.sqlite'
        self.db = connect(self.db_path)

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    # -- 工具 ------------------------------------------------------------
    def device(self, name, baseline=BASELINE):
        return LegacyPool(str(self.root / name), baseline=baseline)

    def service(self, devices):
        return ReplicaService(self.db, devices)

    def image_hash(self):
        return hashlib.sha256(self.db_path.read_bytes()).hexdigest()

    # ------------------------------------------------------------------
    # 1) 受理路径：前置回执未到不能下发，applied 后才可下发
    # ------------------------------------------------------------------
    def test_predecessor_receipt_gates_dispatch_on_same_path(self):
        fixture(self.db, 'lease_normal.json', 'lease')
        fixture(self.db, 'plan_normal.json', 'plan')
        command = {'op': 'dispatch', 'event_id': 'send2', 'step': 'step-2',
                   'holder': 'controller-a', 'at': 11}
        self.assertEqual(plan.run(self.db, command)['decision'],
                         'predecessor_unconfirmed')
        receipt = {'op': 'receipt', 'event_id': 'r1', 'id': 'r1',
                   'step': 'step-1', 'term': 1,
                   'token': 'domain-a:1:external-slot-a', 'effect': 'applied'}
        self.assertEqual(takeover.run(self.db, receipt)['decision'],
                         'effect_confirmed')
        self.assertEqual(plan.run(self.db, dict(command, event_id='send2-b'))
                         ['decision'], 'dispatched')

    # ------------------------------------------------------------------
    # 2) 旧池设备接口约束：只增、只放最近、只读总数；回复丢失不影响事实
    # ------------------------------------------------------------------
    def test_legacy_device_only_speaks_add_release_serving(self):
        pool = self.device('dev.json')
        self.assertEqual(pool.serving(), BASELINE)
        self.assertEqual(pool.add(), 1)          # 逐个增加，返回设备序号
        pool.drop_next_reply()
        self.assertIsNone(pool.add())            # 成功回复被丢弃
        self.assertEqual(pool.serving(), BASELINE + 2)  # 但增加确已落盘
        # 重新打开设备文件：状态独立持久化，不依赖控制器 SQLite。
        reopened = LegacyPool(str(self.root / 'dev.json'))
        self.assertEqual(reopened.serving(), BASELINE + 2)
        reopened.release()                       # 只排队，不立即弹出
        self.assertEqual(reopened.serving(), BASELINE + 2)
        popped = reopened.restart()              # 掉电复机后旧释放才执行
        self.assertEqual(popped, [2])            # LIFO：最近分配的那份
        self.assertEqual(reopened.serving(), BASELINE + 1)
        self.assertFalse(hasattr(reopened, 'allocate_by_request_id'))

    # ------------------------------------------------------------------
    # 3) 路线 A：独立池实扩两份，批次服务四份，结束归还，基线仍两份
    # ------------------------------------------------------------------
    def test_route_a_independent_pool_borrow_two_return_two(self):
        floor = self.device('floor.json')
        batch = self.device('batch.json', baseline=0)
        svc = self.service({'floor': floor, 'batch': batch})
        svc.register_pool('floor', 'floor', BASELINE)
        svc.register_pool('batch', 'batch', 0)
        svc.publish_batch('ev-batch', quota=2)
        svc.probe('p0-floor', 'floor', 1)
        svc.probe('p0-batch', 'batch', 1)

        # 实际扩两份，只给批次使用。
        r1 = svc.allocate('ev-a1', 'req-a1', 'batch', 'batch-controller',
                          'batch', batch_id='ev-batch')
        r2 = svc.allocate('ev-a2', 'req-a2', 'batch', 'batch-controller',
                          'batch', batch_id='ev-batch')
        self.assertEqual(r1['decision'], 'observed')
        self.assertEqual(r2['decision'], 'observed')
        self.assertEqual(batch.serving(), 2)
        # 第一轮验证可服务四份负载：基线两份 + 批次两份。
        self.assertEqual(floor.serving() + batch.serving(), 4)
        quota = svc.quota_status('ev-batch')
        self.assertTrue(quota['honored'])       # 公布配额实际可用才算兑现
        self.assertEqual(quota['usable'], 2)

        # 批次结束只归还本次试跑借来的两份；设备是 LIFO，必须按借入的
        # 逆序归还（先还后借的 req-a2，再还 req-a1）。
        self.assertEqual(svc.release('ev-rel2', 'req-a2', 'batch-controller')
                         ['decision'], 'release_accepted')
        self.assertEqual(svc.pump_device('ev-pump2', 'batch')['decision'],
                         'observed')
        self.assertEqual(svc.release('ev-rel1', 'req-a1', 'batch-controller')
                         ['decision'], 'release_accepted')
        self.assertEqual(svc.pump_device('ev-pump1', 'batch')['decision'],
                         'observed')
        self.assertEqual(batch.serving(), 0)
        self.assertEqual(floor.serving(), BASELINE)   # 机房基线原封不动
        for rid in ('req-a1', 'req-a2'):
            self.assertEqual(one(self.db, 'SELECT state FROM replica_requests '
                                           'WHERE req_id=?', (rid,))['state'],
                             'released')
        closed = svc.close_batch('ev-close', 'ev-batch')
        self.assertEqual(closed['decision'], 'batch_closed')
        self.assertEqual(closed['residual_usable'], 0)

    # ------------------------------------------------------------------
    # 4) 路线 B：保底长期追加一份（基线抬到 3），仅借一份给批次
    # ------------------------------------------------------------------
    def test_route_b_floor_addition_plus_one_borrowed(self):
        floor = self.device('floor.json')
        batch = self.device('batch.json', baseline=0)
        svc = self.service({'floor': floor, 'batch': batch})
        svc.register_pool('floor', 'floor', BASELINE)
        svc.register_pool('batch', 'batch', 0)
        svc.publish_batch('b-batch-id', quota=1)
        svc.probe('b-p0', 'floor', 1)

        # 保底许可长期追加一份机房副本：基线随实测跃迁抬升。
        svc.allocate('b-floor-add', 'req-floor', 'floor', 'floor-controller',
                     'floor')
        self.assertEqual(one(self.db, 'SELECT baseline FROM replica_pools '
                                      "WHERE pool_id='floor'")['baseline'], 3)
        # 再借一份给这次批次（独立池，LIFO 永远碰不到保底副本）。
        svc.allocate('b-borrow', 'req-borrow', 'batch', 'batch-controller',
                     'batch', batch_id='b-batch-id')
        self.assertEqual(floor.serving() + batch.serving(), 4)
        self.assertTrue(svc.quota_status('b-batch-id')['honored'])

        # 批次关停：只还借来的那份，机房仍实际服务三份。
        svc.release('b-rel', 'req-borrow', 'batch-controller')
        svc.pump_device('b-pump', 'batch')
        self.assertEqual(batch.serving(), 0)
        self.assertEqual(floor.serving(), 3)
        recon = svc.reconcile('floor', 'b-recon-floor')
        self.assertTrue(recon['floor_safe'])
        self.assertEqual(recon['baseline'], 3)
        closed = svc.close_batch('b-close', 'b-batch-id')
        self.assertEqual(closed['residual_usable'], 0)

    # ------------------------------------------------------------------
    # 5) 增加已落盘但回复丢失：探测跃迁即证据，不能假定没有实际增加
    # ------------------------------------------------------------------
    def test_lost_add_reply_is_still_evidenced_by_probe(self):
        batch = self.device('lost.json', baseline=0)
        svc = self.service({'lost': batch})
        svc.register_pool('lost', 'batch', 0)
        svc.publish_batch('lost-batch', quota=1)
        batch.drop_next_reply()
        out = svc.allocate('lost-add', 'req-lost', 'lost',
                           'batch-controller', 'batch', batch_id='lost-batch')
        self.assertFalse(batch._lost)             # 故障位已被消费
        self.assertEqual(out['decision'], 'observed')
        self.assertEqual(one(self.db, "SELECT state FROM replica_requests "
                                      "WHERE req_id='req-lost'")['state'],
                         'evidenced')
        self.assertTrue(svc.quota_status('lost-batch')['honored'])

    # ------------------------------------------------------------------
    # 6) 双恢复世界：中央影像一致、总数都是 3，冷探测不得臆断归属
    # ------------------------------------------------------------------
    def _identical_central_image(self):
        """构造两个世界共享的控制器影像：b1 已受理但无任何跃迁证据。"""
        floor = self.device('twin-floor.json')
        batch = self.device('twin-batch.json', baseline=0)
        svc = self.service({'twin-floor': floor, 'twin-batch': batch})
        svc.register_pool('twin-floor', 'floor', BASELINE)
        svc.register_pool('twin-batch', 'batch', 0)
        svc.publish_batch('twin-batch', quota=1)
        # 只走受理路径，不触碰设备：模拟掉电前派发已落账、结果未知。
        self.assertEqual(replica_run(self.db, {
            'op': 'allocate', 'event_id': 'twin-alloc', 'req_id': 'req-b1',
            'pool_id': 'twin-batch', 'party': 'batch-controller',
            'kind': 'batch', 'batch_id': 'twin-batch'})['decision'],
            'allocation_accepted')
        return svc

    def test_two_recoveries_same_image_same_count_different_truth(self):
        self._identical_central_image()
        image = self.image_hash()

        worlds = {}
        for name in ('world-borrow', 'world-floor'):
            wdir = self.root / name
            wdir.mkdir()
            shutil.copy(self.db_path, wdir / 'controller.sqlite')
            # 设备目录按世界独立播种：两份世界的物理真相不同。
            if name == 'world-borrow':
                # 第三份是批次已实际借到但未确认的。
                dev = LegacyPool(str(wdir / 'twin-batch.json'), baseline=0)
                dev.add()
                LegacyPool(str(wdir / 'twin-floor.json'), baseline=BASELINE)
            else:
                # 第三份是机房加的；原批次借入从未作用。
                LegacyPool(str(wdir / 'twin-batch.json'), baseline=0)
                LegacyPool(str(wdir / 'twin-floor.json'), baseline=BASELINE + 1)
            wdb = connect(wdir / 'controller.sqlite')
            devices = {pid: LegacyPool(str(wdir / (pid + '.json')))
                       for pid in ('twin-floor', 'twin-batch')}
            worlds[name] = (wdb, ReplicaService(wdb, devices), wdir, devices)

        for wdb, wsvc, wdir, devices in worlds.values():
            self.assertEqual(hashlib.sha256(
                (wdir / 'controller.sqlite').read_bytes()).hexdigest(), image)

        results = {}
        for name, (wdb, wsvc, wdir, devices) in worlds.items():
            # 冷恢复只读探测：不归因任何增加。
            obs = wsvc.recovery_probe(name + ':rec-floor', 'twin-floor', 9)
            obs_b = wsvc.recovery_probe(name + ':rec-batch', 'twin-batch', 9)
            self.assertEqual(obs['serving'] + obs_b['serving'], 3)
            recon = wsvc.reconcile('twin-batch', name + ':recon')
            # b1 在两个世界都仍是待核的 requested：总数相同不足以证明归属。
            self.assertEqual([o['state'] for o in recon['outstanding']
                              if o['req_id'] == 'req-b1'], ['requested'])
            # 未获确证不得归还：没有外端证据，LIFO 释放会伤害机房服务。
            self.assertEqual(
                wsvc.release(name + ':rel', 'req-b1', 'batch-controller')
                ['decision'], 'release_attribution_unproven')
            self.assertEqual(wsvc.quota_status('twin-batch')['usable'], 0)
            results[name] = (wdb, wsvc, devices)

        # 世界一（批次借入真实作用）：旧借入在中央影像里仍无跃迁证据，
        # 先作废待核项；物理上那一副本仍在，重新探测确认现场后，再以
        # 全程目击的新操作完成“借入→归还”路线；机房基线两份不受影响。
        wdb1, svc1, dev1 = results['world-borrow']
        self.assertEqual(svc1.void('w1:void', 'req-b1')['decision'],
                         'void_quarantined')
        # 重新建立“当前现场”观测点：批次池实际有 1 份在服务。
        baseline_obs = svc1.probe('w1:baseline', 'twin-batch', 10,
                                  witness='recovery')
        self.assertEqual(baseline_obs['serving'], 1)
        # 新借入由本任期全程目击：设备再加一份，探测到 1→2 的跃迁。
        svc1.allocate('w1:add', 'req-w1', 'twin-batch', 'batch-controller',
                      'batch', batch_id='twin-batch')
        self.assertEqual(one(wdb1, "SELECT state FROM replica_requests "
                                   "WHERE req_id='req-w1'")['state'],
                         'evidenced')
        self.assertEqual(svc1.quota_status('twin-batch')['usable'], 1)
        # 归还新借入的这份：它是当前逻辑栈顶，LIFO 弹出归属确定。
        svc1.release('w1:rel', 'req-w1', 'batch-controller')
        svc1.pump_device('w1:pump', 'twin-batch')
        self.assertEqual(one(wdb1, "SELECT state FROM replica_requests "
                                   "WHERE req_id='req-w1'")['state'],
                         'released')
        self.assertEqual(dev1['twin-batch'].serving(), 1)
        self.assertEqual(dev1['twin-floor'].serving(), BASELINE)

        # 世界二（第三份是机房追加，原借入未作用）：现场证据把混合池基线
        # 抬到 3，并作废从未作用的借入；机房必须持续实际服务三份。
        wdb2, svc2, dev2 = results['world-floor']
        attest = svc2.floor_attest('w2:attest', 'twin-floor',
                                   void_req='req-b1')
        self.assertEqual(attest['decision'], 'floor_attested')
        self.assertEqual(attest['baseline'], 3)
        self.assertEqual(one(wdb2, "SELECT state FROM replica_requests "
                                   "WHERE req_id='req-b1'")['state'],
                         'quarantined')
        self.assertTrue(svc2.reconcile('twin-floor', 'w2:recon')['floor_safe'])
        self.assertEqual(dev2['twin-floor'].serving(), 3)
        self.assertEqual(svc2.quota_status('twin-batch')['usable'], 0)
        for wdb, _, _ in results.values():
            wdb.close()

    # ------------------------------------------------------------------
    # 7) 迟到的旧释放复机后执行，不能命中新补的机房保底（混合池）
    # ------------------------------------------------------------------
    def test_late_release_cannot_hit_new_floor_replica_in_mixed_pool(self):
        mixed = self.device('mixed.json')
        svc = self.service({'mixed': mixed})
        svc.register_pool('mixed', 'mixed', BASELINE)
        svc.publish_batch('mix-batch', quota=1)
        svc.probe('mix:p0', 'mixed', 1)
        svc.allocate('mix:borrow', 'req-mix', 'mixed', 'batch-controller',
                     'batch', batch_id='mix-batch')
        self.assertEqual(mixed.serving(), 3)
        # 批次归还指令已被设备受理，但控制器掉电，弹出尚未执行。
        self.assertEqual(svc.release('mix:rel', 'req-mix',
                                     'batch-controller')['decision'],
                         'release_accepted')
        self.assertEqual(mixed.serving(), 3)  # 设备只排队

        # 故障窗口：新任期在同一设备补了一份机房保底（设备级交错）。
        mixed.add()
        self.assertEqual(mixed.serving(), 4)
        # 复机第一次探测：待释放期间数量反而增加，归属不可信，立即隔离，
        # 旧释放永远不允许按 req-mix 记账归还。
        probe = svc.probe('mix:recovery', 'mixed', 2, witness='recovery')
        self.assertEqual(probe['decision'], 'pool_quarantined')
        self.assertEqual(one(self.db, "SELECT state FROM replica_pools "
                                      "WHERE pool_id='mixed'")['state'],
                         'quarantined')
        # 复机 pump 执行排队的旧释放（物理弹出新补的保底），控制器因池已
        # 隔离只记录观测，绝不把它结算成 req-mix 的归还。
        out = svc.pump_device('mix:pump', 'mixed')
        self.assertEqual(out['decision'], 'pool_quarantined')
        self.assertEqual(mixed.serving(), 3)
        self.assertEqual(one(self.db, "SELECT state FROM replica_requests "
                                      "WHERE req_id='req-mix'")['state'],
                         'release_pending')
        # 隔离后任何进一步变更都被拒绝，机房服务不再被破坏。
        self.assertEqual(
            svc.allocate('mix:again', 'req-again', 'mixed',
                         'floor-controller', 'floor')['decision'],
            'pool_denied')

    # ------------------------------------------------------------------
    # 8) 无证据不能归还；真实回执也不能替代外端证据
    # ------------------------------------------------------------------
    def test_no_proof_no_return_and_receipt_does_not_fabricate(self):
        batch = self.device('proof.json', baseline=0)
        svc = self.service({'proof': batch})
        svc.register_pool('proof', 'batch', 0)
        svc.publish_batch('proof-batch', quota=1)
        # 无关联 step 的回执：主路径拒绝，也不产生任何副本视图。
        view = takeover.run(self.db, {
            'op': 'receipt', 'event_id': 'proof-receipt', 'id': 'rcp-p',
            'step': 'step-x', 'term': 1, 'token': 'tok',
            'effect': 'applied'})
        self.assertEqual(view['decision'], 'receipt_rejected')
        self.assertNotIn('replica', view)
        # 关联了 step_id 的借入只受理不探测：回执只登记，不能变成可消费副本。
        replica_run(self.db, {
            'op': 'allocate', 'event_id': 'proof-alloc2', 'req_id': 'req-p2',
            'pool_id': 'proof', 'party': 'batch-controller',
            'kind': 'batch', 'batch_id': 'proof-batch', 'step_id': 'step-y'})
        parked = takeover.run(self.db, {
            'op': 'receipt', 'event_id': 'proof-receipt2', 'id': 'rcp-p2',
            'step': 'step-y', 'term': 1, 'token': 'tok2',
            'effect': 'applied'})
        self.assertEqual(parked['replica']['decision'],
                         'receipt_parked_pending_evidence')
        self.assertEqual(one(self.db, "SELECT state FROM replica_requests "
                                      "WHERE req_id='req-p2'")['state'],
                         'requested')
        self.assertEqual(svc.quota_status('proof-batch')['usable'], 0)
        self.assertEqual(svc.release('proof-rel', 'req-p2',
                                     'batch-controller')['decision'],
                         'release_attribution_unproven')

    # ------------------------------------------------------------------
    # 9) 批次关停后迟到的旧确认不能重建可消费副本
    # ------------------------------------------------------------------
    def test_late_receipt_after_close_is_quarantined(self):
        batch = self.device('late.json', baseline=0)
        svc = self.service({'late': batch})
        svc.register_pool('late', 'batch', 0)
        svc.publish_batch('late-batch', quota=1)
        svc.allocate('late-add', 'req-late', 'late', 'batch-controller',
                     'batch', batch_id='late-batch', step_id='step-late')
        svc.release('late-rel', 'req-late', 'batch-controller')
        svc.pump_device('late-pump', 'late')
        closed = svc.close_batch('late-close', 'late-batch')
        self.assertEqual(closed['residual_usable'], 0)
        out = takeover.run(self.db, {
            'op': 'receipt', 'event_id': 'late-rcp', 'id': 'rcp-late',
            'step': 'step-late', 'term': 1, 'token': 'tok-late',
            'effect': 'applied'})
        self.assertEqual(out['replica']['decision'],
                         'late_receipt_quarantined')
        self.assertEqual(svc.quota_status('late-batch')['usable'], 0)

    # ------------------------------------------------------------------
    # 10) takeover inherit/compensate 必须有副本侧真实证据
    # ------------------------------------------------------------------
    def test_takeover_inherit_and_compensate_require_replica_evidence(self):
        fixture(self.db, 'lease_normal.json', 'lease')
        fixture(self.db, 'plan_normal.json', 'plan')
        batch = self.device('tk.json', baseline=0)
        svc = self.service({'tk': batch})
        svc.register_pool('tk', 'batch', 0)
        svc.publish_batch('tk-batch', quota=1)
        # 把借入挂到 plan 的 step-1 上，只受理不探测（无外端证据）。
        replica_run(self.db, {
            'op': 'allocate', 'event_id': 'tk-alloc', 'req_id': 'req-tk',
            'pool_id': 'tk', 'party': 'controller-a',
            'kind': 'batch', 'batch_id': 'tk-batch', 'step_id': 'step-1'})
        lease.run(self.db, {'op': 'elect', 'event_id': 'tk-e2',
                            'domain': 'domain-a', 'term': 2,
                            'holder': 'controller-b', 'at': 21, 'until': 40})
        takeover.run(self.db, {'op': 'open', 'event_id': 'tk-open',
                               'id': 'tk-case', 'step': 'step-1',
                               'new_term': 2, 'holder': 'controller-b',
                               'at': 22})
        # 即使业务回执 applied，副本侧没有实测证据也不许 inherit。
        takeover.run(self.db, {'op': 'receipt', 'event_id': 'tk-rcp',
                               'id': 'tk-receipt', 'step': 'step-1',
                               'term': 1,
                               'token': 'domain-a:1:external-slot-a',
                               'effect': 'applied'})
        self.assertEqual(
            takeover.run(self.db, {'op': 'resolve', 'event_id': 'tk-res',
                                   'id': 'tk-case', 'holder': 'controller-b',
                                   'mode': 'inherit', 'report': 'rep',
                                   'at': 23})['decision'],
            'inherit_unproven')
        # 探测跃迁补齐外端证据后 inherit 放行。
        batch.add()
        svc.probe('tk-probe', 'tk', 24, witness='transition')
        self.assertEqual(
            takeover.run(self.db, {'op': 'resolve', 'event_id': 'tk-res2',
                                   'id': 'tk-case', 'holder': 'controller-b',
                                   'mode': 'inherit', 'report': 'rep2',
                                   'at': 25})['decision'],
            'takeover_complete')

    # ------------------------------------------------------------------
    # 11) 旧历史不足：恢复只待核，不伤害机房服务
    # ------------------------------------------------------------------
    def test_recovery_with_thin_history_only_pends_never_harms_floor(self):
        # 用一个没有任何控制器事件的设备目录模拟“旧历史不足”。
        fresh = self.device('thin.json')
        fresh.release()  # 设备侧存在一个来源不明的待执行释放
        wdb = connect(self.root / 'thin.sqlite')
        svc = ReplicaService(wdb, {'thin': LegacyPool(
            str(self.root / 'thin.json'))})
        svc.register_pool('thin', 'floor', BASELINE)
        # 复机执行旧释放后探测：基线被设备级操作打穿时立即隔离保护。
        out = svc.pump_device('thin-pump', 'thin')
        self.assertEqual(out['serving'], BASELINE - 1)
        self.assertEqual(out['decision'], 'floor_baseline_breached')
        self.assertEqual(one(wdb, "SELECT state FROM replica_pools "
                                  "WHERE pool_id='thin'")['state'],
                         'quarantined')
        # 隔离池上的一切变更都被拒绝，不会继续破坏服务。
        self.assertEqual(
            svc.allocate('thin-add', 'req-thin', 'thin',
                         'floor-controller', 'floor')['decision'],
            'pool_denied')
        wdb.close()

    # ------------------------------------------------------------------
    # 12) 全部副本事件可重放：本地约束确定，设备不被二次触碰
    # ------------------------------------------------------------------
    def test_replica_events_replay_without_touching_device(self):
        floor = self.device('rp-floor.json')
        batch = self.device('rp-batch.json', baseline=0)
        svc = self.service({'rp-floor': floor, 'rp-batch': batch})
        svc.register_pool('rp-floor', 'floor', BASELINE)
        svc.register_pool('rp-batch', 'batch', 0)
        svc.publish_batch('rp-batch', quota=2)
        svc.probe('rp-p0', 'rp-batch', 1)
        svc.allocate('rp-a1', 'req-rp1', 'rp-batch', 'batch-controller',
                     'batch', batch_id='rp-batch')
        batch.drop_next_reply()
        svc.allocate('rp-a2', 'req-rp2', 'rp-batch', 'batch-controller',
                     'batch', batch_id='rp-batch')
        svc.release('rp-rel1', 'req-rp1', 'batch-controller')
        svc.pump_device('rp-pump1', 'rp-batch')
        svc.release('rp-rel2', 'req-rp2', 'batch-controller')
        svc.pump_device('rp-pump2', 'rp-batch')
        svc.close_batch('rp-close', 'rp-batch')
        before = batch.serving()
        report = replay(self.db_path)
        self.assertTrue(report['verified'], report['differences'])
        # 重放过程只重放本地事件，设备文件没有被再次 add/release。
        self.assertEqual(batch.serving(), before)
        self.assertEqual(floor.serving(), BASELINE)

    # ------------------------------------------------------------------
    # 13) 串行化围栏：同一池在途变更未结算时拒绝新派发
    # ------------------------------------------------------------------
    def test_pool_busy_fence_serializes_in_flight_changes(self):
        batch = self.device('busy.json', baseline=0)
        svc = self.service({'busy': batch})
        svc.register_pool('busy', 'batch', 0)
        svc.publish_batch('busy-batch', quota=2)
        # 只受理不探测，人为保留一个 requested 在途。
        self.assertEqual(replica_run(self.db, {
            'op': 'allocate', 'event_id': 'busy-a1', 'req_id': 'req-busy1',
            'pool_id': 'busy', 'party': 'c', 'kind': 'batch',
            'batch_id': 'busy-batch'})['decision'], 'allocation_accepted')
        self.assertEqual(
            svc.allocate('busy-a2', 'req-busy2', 'busy', 'c',
                         'batch', batch_id='busy-batch')['decision'],
            'pool_busy')


if __name__ == '__main__':
    unittest.main()

# 控制器领导权及补偿交接庭

离线模拟控制器副本的资源域主控权、调谐承诺和外部动作接管。Python 3.11+ 标准库、SQLite；无真实集群或外部副作用。

- `lease` 登记资源域成员，按单调任期选主、续租及隔离旧主。
- `plan` 固定目标修订与有依赖的动作；下发时核当前任期和目标。
- `takeover` 收取绑定原动作令牌的外部回执。新主可依据已证实效果继承、持补偿回执撤销，或隔离不明动作。

```sh
python -m leadercourt demo --db demo.sqlite
python -m leadercourt replay --db demo.sqlite
python -m unittest discover -s tests -v
```

每个子系统分别有 `fixtures/<入口>_normal.json` 与 `_failure.json`。各入口可用 `--fixture` 单独调用，同一数据库上按 demo 顺序运行。原始命令和结果在 SQLite 事务内记入事件；`replay` 从空库重新执行并逐业务表比较。固定数字时刻仅用于本地可复现实验，实际控制器接入与可信回执源超出项目边界。

The isolated operational examples add availability budgets based on failed
step receipts, a node-local artifact mirror with layer pins, and byte-limited
operator review packets. On a fresh database run `lease_normal.json` with
`lease`, then `plan_normal.json` with `plan`. On that database, each of
`availability`, `mirror`, and `retention` accepts its matching
`fixtures/<command>_examples.json`. All three are included in database replay.

`fixtures/mirror_migration_examples.json` is the offline A/B migration
workflow. Register old/new manifests and approved full/delta sources, then run
`plan_migration`; the planner searches source and eviction order instead of
assuming fixture order. Pulls persist one-byte shards plus completion receipts
in SQLite, so closing/reopening the database is a restart. A target is readable
only after digest/length verification promotes it into `mirror_layers`.

The capacity-13 A/B fixture demonstrates both authorization modes:

- `independent`: verify/publish/hand off A, evict A's unshared old layer, then
  resume B's receipted two-shard delta. Predicted and observed peak is 11
  bytes and new migration network use is 5 bytes (A full 3 + B delta 2).
- `group`: an early A publication is rejected, B switches from delta to its
  approved full source, and both resources become visible at one group
  publication point. Peak is 12 bytes and network use is 6 bytes (3 + 3); the
  delta route would peak at 14 and is reported with the capacity reason.

Current domain membership is rechecked at publication. A lease/domain member
change therefore revokes new-version eligibility, while existing mirror pins
remain until an explicit `unpin`/reader release. Run it with:

```sh
python -m leadercourt lease --db demo.sqlite --fixture fixtures/lease_normal.json
python -m leadercourt mirror --db demo.sqlite --fixture fixtures/mirror_migration_examples.json
python -m leadercourt replay --db demo.sqlite
```

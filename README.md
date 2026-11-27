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

## Session availability settlement

`availability` keeps the legacy failed-step union accounting
(`budget`/`observe`/`assess` without `protocol`) and adds offline session
settlement. A `path` is a recovery path identified by `(domain, name)`.
A `batch` is a fixed set of already-established customer sessions with a
demand window and the only paths its clients may use. `probe` evidence proves
a path in exactly its own interval; probes tied to a takeover action `step`
stay pending until a verified receipt exists. `reconnect` records an explicit
re-establishment receipt and its effective time.

`assess` settles one incident under a signed protocol:

- `client`: the batch stays pinned to the path proven by the earliest
  successful probe and cannot move, even when an adjacent interval proves
  another allowed path, until a reconnect receipt is recorded.
- `interval`: each probe request is reconnectable, so adjacent proven
  intervals may each cover their own demand.

Both report demand and covered session volume-time, unavailable volume-time,
remaining allowance, per-batch credited/peak served sessions, the paths and
evidence each figure rests on, and the reason any segment could not be fully
served (`unproven_path`, `no_reconnect_receipt`, `capacity_short`).
Assessments are immutable: a later verified takeover receipt that changes a
relied-on interval only marks the affected evidence and batches, while
`audit` keeps returning the original figures. `fixtures/availability_protocol_examples.json`
and `fixtures/availability_boundary_examples.json` are replayable examples.

```sh
python -m leadercourt availability --db demo.sqlite --fixture fixtures/availability_protocol_examples.json
python -m leadercourt replay --db demo.sqlite
```

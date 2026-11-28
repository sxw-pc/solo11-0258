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

The `experiment` command accepts exposure and response outcomes for a specific
stored revision. The `recovery` command captures the latest complete set of
resource goals in a domain and restores the fixed version into a simulated
target. Run `lease_normal.json`, then `plan_normal.json`, then pass the
corresponding `fixtures/<command>_examples.json` to either command. These tables
are included in the replay check.

The `field-control` command simulates per-field control handoff in front of an
unmodifiable legacy sidecar that only understands a holistic `mode`
(`drain`→`(false,true)`, `serve`→`(true,false)`), keeps its own persistent
queue, and returns generic field-agnostic applied receipts. A coordination
channel tracks the durable queue cursor and per-incarnation field grants, so an
independent `admit` owner can be delivered either after the execution boundary
is provably drained (`drain-wait`) or onto an isolated sidecar with a fresh
object incarnation (`isolate`). Legacy mode rewrites are filtered per field and
can never overwrite a transferred field; the actual stored binary tuple (which
can represent `(true,true)`) is the source of truth. After `lease_normal.json`
and `plan_normal.json`, pass `fixtures/field_control_examples.json`; its tables
and events are included in database replay.

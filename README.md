# 控制器领导权及补偿交接庭

离线模拟控制器副本的资源域主控权、调谐承诺和外部动作接管。Python 3.11+ 标准库、SQLite；无真实集群或外部副作用。

- `lease` 登记资源域成员，按单调任期选主、续租及隔离旧主。
- `plan` 固定目标修订与有依赖的动作；下发时核当前任期、围栏令牌与维护承诺槽。
- `takeover` 收取绑定原动作令牌的外部回执。新主可依据已证实效果继承、持补偿回执撤销，或隔离不明动作。
- `window` 按维护窗签发整组变更承诺：整组时序可排齐才获准，按服务优先级在清空（drain）或应急储备（reserve）授权下求解决定具体槽位；逐步骤最早空槽匹配仅作违规对照。

```sh
python -m leadercourt demo --db demo.sqlite
python -m leadercourt scenario --db scenario.sqlite --fixture fixtures/window_scenario.json
python -m leadercourt replay --db scenario.sqlite
python -m unittest discover -s tests -v
```

`window` 的整组规则：已确认前驱是固定时点；未确认前驱须独占一段连续槽，后继只能排在该段之后；需回退保障的变更还须预留后继紧邻、且故障组不同的备用槽。两份变更不得复用槽位，已下发未决的槽在收到可核验终态回执前保持占用。任期切换会释放旧任期未使用的承诺（held 槽退回池中），但 in-flight 槽继续占用，直到 `takeover` 回执落定。`naive_greedy` 预览证明只做逐步骤最早空槽匹配会侵占回退槽或固定前驱。

每个子系统分别有 `fixtures/<入口>_normal.json` 与 `_failure.json`，维护窗整组场景在 `fixtures/window_scenario.json`。各入口可用 `--fixture` 单独调用，同一数据库上按 demo 顺序运行。原始命令和结果在 SQLite 事务内记入事件；`replay` 从空库重新执行并逐业务表比较。固定数字时刻仅用于本地可复现实验，实际控制器接入与可信回执源超出项目边界。

# 运维编排器：按范围轮换测试配置（库存 + 探针驱动，生效为准）

一个纯 Python 标准库实现的运维编排器。它从**库存（inventory）**和**探针（probe）**两个来源收集服务实例，按 scope 轮换一份测试配置，并把「命令已送达/已 ACK」与「实例真正加载了新值」严格区分开：队列派发、探针核对、回滚都以**实际生效状态**为唯一推进依据。

针对题目中的三个硬约束：

1. **接到命令却没加载新值** —— Agent 收到 `load_config` 后只回 ACK；加载结果（应用 / 拒绝 / 延迟）由探针读取实例真实的 `loaded_version/value` 判定。拒绝加载场景中 `inst-pay-02` 两次 ACK 都成功，但探针始终看到 `test-cfg-v1` + 加载拒绝错误。
2. **整个副本组不能同时进入维护** —— 引擎安全闸门强制每个副本组同时处于维护（含已发 `maint_on` 未确认）的实例数 ≤ `组大小 - min_available`（默认保留 1 个健康可用）。两种策略都受同一闸门约束，测试逐 tick 校验该不变量，6 组运行 0 违约。
3. **输出能定位阻断后续组的实例** —— 硬失败经重试 + 探针确认回滚后，登记唯一 `Blocker`（实例 ID、副本组、原因、证据、tick、重试次数、被阻断的后续组与实例），报告以 `!! BLOCKER inst-pay-02 [group=rg-pay] ... blocked subsequent groups: rg-worker` 显著输出。

并提供两个**可重跑**的确定性场景（无随机、无墙钟，同一规格两次运行事件轨迹与 SHA256 完全一致），以及**固定批次** vs **按健康可用数滚动**的同场景对比。

## 快速开始

要求 Python 3.11+（仅标准库，无需 pip install）。

```bash
./run_demo.sh                      # 一键跑完整演示（采集→对比→两个场景→重跑校验）

python3 -m ops_orchestrator collect                                   # 库存+探针合并采集
python3 -m ops_orchestrator compare                                   # 全部场景 × 两种策略对比
python3 -m ops_orchestrator run -s reject-load -S fixed               # 拒绝加载 + 固定批次
python3 -m ops_orchestrator run -s reject-load -S rolling --json     # 机器可读结果
python3 -m ops_orchestrator run -s state-delay -S rolling             # 状态延迟 + 健康滚动
python3 -m ops_orchestrator rerun-check -s reject-load                # 两次重跑比对轨迹哈希
python3 -m unittest discover -s tests -v                               # 14 个测试
```

可选参数：`--batch-size N`（固定批次大小，默认 2）、`--min-available N`（每组保留健康副本数，默认 1）、`--max-ticks N`、`--events key|all|none`。

## 目录结构

```
ops_orchestrator/
  model.py        # Instance/ConfigSpec/ProbeObservation/Command/Event/Blocker/Phase
  sources.py      # InventorySource + StaticProbeSource，双源合并采集（缺失/孤儿探针）
  sim.py          # 确定性 Agent 舰队：命令队列、ACK、ok/delay/reject/stuck 脚本、探针
  strategy.py     # FixedBatchStrategy（屏障批次）与 HealthyRollingStrategy（健康可用窗口）
  engine.py       # 编排引擎：tick 循环、探针核对 FSM、维护闸门、重试、回滚、阻断、指标
  scenarios.py    # baseline / reject-load / state-delay 场景脚本与 run_named 入口
  comparison.py   # compare() 对比行、rerun_check() 确定性校验
  report.py       # 中文人类可读报告 + 对比表
  cli.py          # argparse CLI（collect/run/compare/rerun-check）
fixtures/
  inventory.json  # 3 个副本组 × 3 实例，scope env=test/team=platform
  probes.json     # 探针快照（含 2 个无探针实例、1 个库存外孤儿探针、1 个 degraded）
tests/test_orchestrator.py  # 14 个 unittest
run_demo.sh
```

## 核心执行模型（每个虚拟 tick）

```
1. agents.step(t)   排空每实例命令队列 → 命令 ACK（仅代表收到）；按脚本延迟应用/拒绝加载
2. probes.poll(t)   读取每个实例真实 health / loaded_version / loaded_value / maintenance / last_error
3. reconcile(t)     按观测驱动 FSM（只认真实效果）：
                      maint 已确认 → 发 load（attempt++）
                      探针看到目标值且 load_state=applied → 发 maint_off，记 config_effective_confirmed
                      探针看到 rejected → 预算内重试，否则 begin_rollback
                      超过 effect_timeout 仍非目标 → begin_rollback(reason=effect_timeout)
                      回滚后探针确认 old 值 → 发 maint_off → 确认退出维护 → ROLLED_BACK + 登记 Blocker
4. schedule(t)      策略提议候选 → 引擎安全闸门（组维护上限）→ 入队 maint_on
5. snapshot(t)      记录每组观测维护数 / 健康服务数，校验「整组不得全维护」
```

实例生命周期：`pending → maint_entering → loading → exiting → done`；失败支路：`loading → rollback_loading → rollback_exiting → rolled_back → blocker`，后续组实例直接 `blocked`。

关键原则：**`command_acked` 事件与 `config_effective_confirmed` 事件是两回事**。例如 state-delay 中 `inst-api-02` 的 load 命令在 `t=7` 被 ACK，探针直到 `t=19` 才确认 `test-cfg-v2` 生效（12 tick 传播延迟）；reject-load 中 `inst-pay-02` 在 `t=10` ACK 加载命令、`t=11` 探针即报告拒绝。

## 场景与实测对比

虚拟时钟 1 tick = 1 秒模拟时间；以下数字由当前脚本确定性产生（`python3 -m ops_orchestrator compare` 可复现）：

| 场景 | 策略 | 状态 | 耗时 ticks | 生效 | 回滚 | 阻断 | 组内最大维护数 | 最低健康服务数 | 容量风险 tick | 不变量违约 | 阻断实例 |
|---|---|---|---|---|---|---|---|---|---|---|---|
| reject-load | fixed | blocked | 21 | 5 | 1 | 3 | 2 | 1 | 0 | 0 | `inst-pay-02@rg-pay(load_rejected)` |
| reject-load | rolling | blocked | 18 | 5 | 1 | 3 | 2 | 1 | 0 | 0 | `inst-pay-02@rg-pay(load_rejected)` |
| state-delay | fixed | effective | **53** | 9 | 0 | 0 | 2 | **0** | **4** | 0 | - |
| state-delay | rolling | effective | **43** | 9 | 0 | 0 | 2 | **1** | **0** | 0 | - |
| baseline | fixed | effective | 24 | 9 | 0 | 0 | 2 | 1 | 0 | 0 | - |
| baseline | rolling | effective | 24 | 9 | 0 | 0 | 2 | 1 | 0 | 0 | - |

**两种策略的差异（state-delay 脚本）**：

- `fixed`：每批 2 台、批间屏障。`rg-api` 第一批把快实例 `inst-api-01`(延迟 2) 与慢实例 `inst-api-02`(延迟 12) 绑在一起，第一批必须等最慢者；第三台 `inst-api-03` 即使在 `t=5` 就空出维护槽也必须等到 `t=15` 批次屏障解除。且固定批次不看探针健康：脚本中 `inst-api-03` 前 6 tick 为 unhealthy，固定批次仍把另外 2 台拉入维护，导致 `rg-api` 在 4 个 tick 内**健康服务数为 0**（虽然没有违反「整组全维护」的字面闸门，但容量风险被指标捕获）。
- `rolling`：窗口大小 = `探针健康副本数 - min_available`，无批次屏障，任一实例确认生效并退出维护后立即补位；候选实例不健康则跳过（`rolling_skip_unhealthy` 事件）。结果 43 ticks 完成（快 10 ticks / 19%），全程每组至少 1 个健康服务副本，0 容量风险 tick。

**拒绝场景的定位输出**（节选自 `run -s reject-load -S fixed`）：

```
!! BLOCKER inst-pay-02 [group=rg-pay] at t=15 reason=load_rejected attempts=2
!!   evidence: agent accepted the command but the loader rejected test-cfg-v2;
!!     last error: CONFIG_LOAD_REJECTED: schema validation failed for test-cfg-v2
!!     (validator expects key 'rollout.test_value' as integer; got string
!!     'canary-7f3a'; agent validator v3.1 stale)
!!   blocked subsequent groups: rg-worker
...
t= 10 [command_acked               ] inst-pay-02  inst-pay-02 acked load_config cmd-0013
t= 11 [agent_load_rejected         ] inst-pay-02  inst-pay-02 loader rejected the new value: ...
t= 11 [load_retry_scheduled       ] inst-pay-02  ... retrying attempt 2 after actual rejection
t= 13 [agent_load_rejected         ] inst-pay-02  ...
t= 13 [rollback_dispatched         ] inst-pay-02  initiating probe-verified rollback (load_rejected)
t= 14 [rollback_effective_confirmed] inst-pay-02  probe confirms rollback to actual test-cfg-v1=stable-1a2b
t= 15 [instance_rolled_back        ] inst-pay-02  ...
t= 15 [group_blocked               ] rg-worker   group rg-worker will not enter rotation:
                                                     blocked by inst-pay-02 [rg-pay] (load_rejected)
```

被阻断的 `rg-worker` 三台实例在实例表中 `phase=blocked`、`load_attempts=0`，证明它们根本没有进入轮换；同一 `rg-pay` 组内的 `inst-pay-01/03` 正常生效（阻断策略只冻结**后续组**）。

## 可重跑性

- 场景脚本是纯数据表（每实例 `BehaviorSpec`：`ok` + `apply_delay` / `reject` + 错误 / `stuck` / `health_until`），时钟为整数 tick，无随机数、无系统时间。
- `rerun-check` 连续运行两次，比较完整事件列表与规范化 JSON 的 SHA256（结果中显示为 16 位 `trace_hash`）。实测 reject-load/rolling 两次哈希均为 `36792d40250e7e6c`，60 个事件逐条一致。
- 测试 `test_two_full_runs_have_identical_events` 对三个场景 × fixed 全部校验两次运行事件相等。

## 接入真实环境 / 扩展

- 替换 `fixtures/inventory.json`（或 `collect --inventory path`）即可接入真实库存格式；`InventorySource` 按 `groups[].instances[]` 解析，scope 由实例 `tags` 匹配。
- 真实探针可实现与 `AgentFleet.poll()` 相同的 `dict[instance_id, ProbeObservation]` 接口，替换引擎中的 `AgentFleet`；引擎 FSM 不依赖模拟器。
- 新增场景：在 `scenarios.py` 的 `SCENARIO_BUILDERS` 注册一个返回 `ScenarioSpec(name, description, behaviors, config)` 的函数即可被 CLI `--scenario` 和 `compare` 发现。
- 自定义故障可直接用 `Orchestrator(inventory, target, behaviors, strategy, config)` 驱动（测试中的 `stuck` 超时回滚用例即如此）。
- `run --json` / `compare --json` 输出完整 `RunResult`（含事件流、每 tick 快照、阻断证据、指标与哈希），便于上层系统消费。

## 测试覆盖

`python3 -m unittest discover -s tests -v`（14 项，约 0.15s）：

- 双源采集合并：匹配 / 缺探针 / 孤儿探针 / JSON CLI；
- 安全不变量：3 场景 × 2 策略逐 tick 校验任何组维护数 ≤ 组大小 − 1，0 违约；
- 拒绝加载：阻断实例 ID/组/原因/证据/重试次数、被阻断后续组与实例清单、回滚后实际版本、同组 peer 继续、报告与 CLI 输出包含定位信息、ACK 先于拒绝且回滚经探针确认；
- 状态延迟：9 台全部生效、慢实例 ACK(t=7)→生效(t=19) 间隔、对比数字（53 vs 43、风险 tick 4 vs 0）；
- 确定性：rerun-check 与三次场景双跑事件/哈希一致、CLI 退出码；
- 超时路径：`stuck` 加载触发 `effect_timeout` → 探针确认回滚 → 阻断 `rg-pay/rg-worker`；
- 结果 JSON 可序列化。

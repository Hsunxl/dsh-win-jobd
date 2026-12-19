# dsh-win-jobd — main 审查与修复报告（fix/main-audit-2026-12-19）

- 仓库：`/workspace/dsh-win-jobd-tdi65kw8`
- 基线：`origin/main` = `524a57d`（"docs: refresh RFC verification totals to wave 5"）
- 工作分支：`fix/main-audit-2026-12-19`（从 `origin/main` 拉出，14 个提交，未碰 `main`、未推送）
- 参考方案：`1487681`（旧分支 `fix/high-risk-stop-settlement` 的整树快照）及其 `FIX_REPORT.md`

## 0. 基线与环境偏差（先说明）

1. **任务给的基线 hash 不存在**：本仓库没有 `8651a5e` 这个对象（`git cat-file -t 8651a5e` 报
   `Not a valid object name`），`origin/main` 实际指向 `524a57d`。本次以 `origin/main` 为基线，
   并已确认它也是**单提交快照**（`git rev-list --count origin/main` = 1），与 `1487681` 无共同
   祖先——所以无法 `cherry-pick`（无 merge base），只能按文件重建。
2. **`1487681` 不只含修复**：它同时把根 `README.md`、`docs/HANDOVER.md`、
   `docs/UPSTREAM_DISCUSSION_9515_RFC.md` 回退到旧版本（少了 bgjobs/dsh-service-console 对比、
   wave-5 的验证计数）。这三个文档 **未移植**，保留 main 的较新版本。
3. 环境：Linux，**无 Rust 工具链**（`cargo`/`rustc` 均不存在，`~/.cargo` 不存在），**无 Windows**；
   Node.js v22.23.4 / npm 10.9.9。`@deepseek-ai/dsh` 未安装，适配器里依赖宿主包的用例走
   `suiteTest` 的 skip 分支（L7 引入）。

## 1. 分支提交清单

| # | commit | 内容 |
| --- | --- | --- |
| 1 | `4f3a4c0` | proto 增补：`query_health.fencing_token`、`attach_events.session_id`、stop 阶段名文档（M4 / 待确认1 / 待确认2） |
| 2 | `ce2e383` | 守护进程：M3 / M4 / L3 / L4 / L5 / L9 / 待确认1 / 待确认2 / 待确认5 + **补齐 main 缺失的 `Transition.allow_terminal` 调用点（编译修复）** |
| 3 | `35879d1` | win-broker：L1 / L2 / 待确认3 |
| 4 | `14b575b` | 适配器：M2 / M4（适配器侧）/ M5 / L6 / L7 / L8 / L9（JSDoc） |
| 5 | `05657cd` | 文档与工具：契约 §10、EVENT_STREAM、三个 README、隐私规则、host-context、mock-sidecar |
| 6 | `1a4a54a` | **A2**：`registry.test.mjs` 缺失的 `startedJob` |
| 7 | `072b31a` | **A1**：pump 在状态迁移时必读日志 |
| 8 | `a6661be` | **A3**：win-broker 两处 `raw()` 显式 `as i64` |
| 9 | `7c1541b` | **B1**：行投影优先于 health 采样 + 禁止状态回退 |
| 10 | `2bc0102` | **B2**：forced stop 不得改写已结算行 |
| 11 | `5d53c1d` | **B3**：未证明的 stop 不再回答 `active_processes_after: 0` |
| 12 | `6eb05d5` | **B4**：配额判定改为看记录的 cause |
| 13 | `c341684` | **B5**：`kill_on_close` / `PARENT_PROCESS` / `DUPLICATE_CLOSE_SOURCE` 行为断言 |
| 14 | `64686e1` | 文档：pump 读取条件与状态优先级（A1/B1） |

## 2. 问题清单（main 上审查到的）

### 2.1 新发现（本轮审查，非既有清单）

| 编号 | 位置 | 问题 | 严重度 |
| --- | --- | --- | --- |
| **A0** | `crates/dsh-win-jobd/src/{registry,lifecycle,stop,session,dispatch}.rs`、`tests/checkin.rs` | `Registry` 的 `Transition` 已声明 `allow_terminal`（`registry.rs:310`），但全仓 **22 处结构体字面量没有初始化该字段**（checkin 2、dispatch 1、lifecycle 5、registry 6、stop 5、session 3）。main 上 `cargo test --workspace` 连编译都过不了，此前 "250 Rust tests passed" 的结论不适用于 main。`probe_loop.rs` / `watchdog.rs` 的调用点都有该字段，说明这是 H1/H2 只落了一半的中断状态 | 阻断 |
| A0b | `crates/win-broker/src/{audit,broker}.rs` | 同一条中断链路的另一半：测试里 `Handle::raw()`（`isize`）直接塞进 `[i64; 3]`，`win-broker` 测试目标编译失败（即清单里的 A3） | 阻断 |

### 2.2 第二轮清单（用户给定）

| 编号 | 位置 | 问题 | 判定 |
| --- | --- | --- | --- |
| A1 | `packages/dsh-win-jobd/src/registry.mjs` `_drain` | L8 只按 `output_bytes_written` 决定是否 `read_output`。作业打完最后一行后安静退出时计数不再前进，唯一携带 `exit_code` 的那次读取被跳过，结算只能落在 `query_health.health.state` 上 → `exitCode`、`detail` 丢失，`failureClass` 也拿不到 | 确认 |
| A2 | `packages/dsh-win-jobd/test/registry.test.mjs` | M5/L6 两条测试引用 `startedJob(...)`，该辅助函数只存在于 `wave2.test.mjs`，运行到即 `ReferenceError` | 确认 |
| A3 | `crates/win-broker/src/{audit,broker}.rs` | 两处 `live.stdio = [read_a.raw(), ...]` 类型不匹配 | 确认 |
| B1 | `registry.mjs` `_drain` / `_applyWireState` | `health.state` 无条件覆盖 `read.state`（health 是独立、更旧的采样）；且 `_applyWireState` 先无条件写 `wireState`，终态行仍可被改回运行态 | 确认 |
| B2 | `crates/dsh-win-jobd/src/stop.rs` | 两处 `Transition` 传 `allow_terminal: request.forced`，强制停止输给自然退出时会改写终态行、追加第二条 `settled`，而 `settled_at_ms` 因 `COALESCE` 仍是旧值 → 状态与时间戳自相矛盾 | 确认 |
| B3 | `stop.rs` | `runtime_missing` 与「调用前已结算」两条分支都写死 `active_processes_after: 0`，而这两条路径没读过计数器 | 确认 |
| B4 | `crates/dsh-win-jobd/src/watchdog.rs` `handle_write_stdin` | 配额条件含 `cap > 0 && written >= cap`，把「刚好写满 cap 后正常退出」误报成 `-32005` | 确认 |
| B5 | `crates/win-broker/src/audit.rs` | L2 把字符串自查换成行为断言时，`kill_on_close`、`PARENT_PROCESS`、`DUPLICATE_CLOSE_SOURCE` 三条 R5 红线掉成「无断言」 | 确认 |

## 3. 修复内容

### 3.1 第一轮（1487681 的方案，按文件重建）

- **M2**：删除 `transport.mjs` RPC 超时、`registry.mjs` `wait()` 超时、`launch.mjs` 优雅停止窗口上的
  `unref()`（等待中的调用必须让进程活着）；`launch.mjs` 启动横幅兜底与 pump 轮询保留 `unref`。
- **M3**：`monitor_job.timeout_ms` 增加 24h 上限与 `checked_add` deadline，越界返回 `-32600`。
- **M4**：`QueryHealthResult` 增加可选 `fencing_token`（additive，v1 报文缺省可解析、空值不序列化）；
  适配器 `_adoptHealthToken` + `_applyVerdict` 在 `-32009` 时用拒绝携带的 token 重试（调用方自带
  token 不重试）。
- **M5**：`uncertain` 投影为 `stopping` + `quarantined`，等 sidecar 真正结算再 `_settle`。
- **L1**：`CONHOST_IN_JOB_NOTE` 与 `spawn.rs` 文档改为「仅当调用方 opt-in `CREATE_NO_WINDOW` 时成立」。
- **L2**：删除仅凭源码字符串的红线自查，改为读取 flag 值 / 拒绝路径 / 文件共享模式的行为断言；
  负向检查改读去注释源码。
- **L3**：`write_stdin` 在终态/状态拒绝之前判定配额，返回 `-32005`（配额事件与强制 stop 不变）。
- **L4**：`uncertain` 事件 payload 用 bump 后的 `fencing_token`（+1）。
- **L5**：sidecar 只安装 `console_ctrl_handler`（C/BREAK 置位并返回 TRUE，其余返回 FALSE 交回默认处理）；
  删除会截断处理链的 `stop::install_ctrl_handler` 安装。
- **L6**：新增 `maxRecords`（默认 256，`0` 关闭），`_settle` 后按插入顺序淘汰最旧终态记录。
- **L7**：`"test": "node --test test/*.test.mjs"`；夹具按 `DSH_INSTALL_ROOT` → Node 解析 → 向上查找，
  缺失时 `suiteTest` 注册为 skip；新增 `test/harness-stub.mjs`；隐私规则新增「机器相关安装根」。
- **L8**：`_bySidecarId` 索引取代 O(n) 扫描；pump 每 tick 每 owner 一次 `list_jobs`，只对日志前进的作业
  发 `read_output`。
- **L9**：pipe 模式 `write_stdin` 显式返回 `-32004`，detail 说明交互输入需要 ConPTY（错误码不变）。
- **待确认1**：`attach_events` 增加可选 `session_id`（`attach_events_for`），分页边界也按会话计算；
  `read_output` 的归属语义补文档。
- **待确认2**：阶段名 `iocp_wait` → `active_process_zero`，注释改为「轮询 `ActiveProcesses`」；R2 未改。
- **待确认3**：控制管道使用与主管道相同 SDDL；`plan_request` 用 `GetHandleInformation` 校验 stdio 与
  `job_handle`（新增 `sys::handle_is_open`）。
- **待确认5**：`record_output` / `record_health` 纳入事务并加终态守卫。

### 3.2 第二轮（阻塞项）

- **A1（`072b31a`）**：`_wireBytesBySidecar` → `_wireRowsBySidecar`，保留整行投影；`_drain` 的读取条件改为
  `bytesMoved || stateMoved || gapPending || 行缺失`。结算前那次 `read_output` 因此保留 `exit_code`，
  `detail` 恢复为 `exit code: N`；未读日志时若投影带 `exit_code` 也采纳。
- **A2（`1a4a54a`）**：按 `wave2.test.mjs` 的实现补 `startedJob` 到 `registry.test.mjs`。
- **A3（`a6661be`）**：两处 `raw() as i64`。
- **B1（`7c1541b`）**：`_drain` 记录 `readHappened`，仅在本 tick 未读行时用 `health.state` 兜底；
  `_applyWireState` 增加两条单调性守卫（终态行拒绝任何投影；`stopping`/`uncertain` 拒绝 running 类状态）。
- **B2（`2bc0102`）**：`stop.rs` 两处 `allow_terminal: false`；`Transition.allow_terminal` 文档改为
  「仅 reconcile 矫正可用」。强制停止仍跳过 fencing CAS，但输掉竞争时返回 `-32004` 让调用方重读行。
- **B3（`5d53c1d`）**：`StopJobResult` / `StopOutcome.active_processes_after` 改为 `Option<u32>`，
  未观测时返回 `null`（键仍存在），真实路径保持 `Some(0)` / `Some(active_after)`。
- **B4（`6eb05d5`）**：配额只认 `failure_class == "quota"`；计数器本身不再作为证据。检查顺序不变。
- **B5（`c341684`）**：`managed_job()` 的 limit flags 用 `QueryInformationJobObject` 读回并做**精确**比较；
  把 helper 侧 `SpawnOptions` 组装抽成 `spawn_options_for` 以断言 `PARENT_PROCESS` / `JOB_LIST` /
  `handle_list` / flags；`DuplicatedHandle` 的 drop 路径用 `GetHandleInformation` 断言句柄已关闭；
  `tests/broker_worker.rs` 增补子进程 `parent_pid == 本进程`。

## 4. 验证命令与真实结果

| 验证 | 命令 | 结果 |
| --- | --- | --- |
| JS 语法 | `node --check src/registry.mjs src/transport.mjs src/launch.mjs test/registry.test.mjs` | 通过 |
| JS 测试 | `cd packages/dsh-win-jobd && npm test` | **171 tests / pass 59 / fail 0 / skipped 112** |
| 隐私扫描 | `node scripts/privacy-audit.mjs` | **0 hits / 162 files**（161 个跟踪文件 + 本报告） |
| A1 行为（独立脚本） | 直连 `WinJobdRegistry` + 内存假 sidecar，见 §4.1 | **PASS**（安静退出后 `exitCode=7`、`detail="exit code: 7"`、`read_output` 次数 +1） |
| B1 行为（独立脚本） | 同上；并在修复前版本复现 | 修复前：等 `stopping` **超时**（health 采样每 tick 翻回 working）；修复后 **PASS** |
| M5 行为（独立脚本） | 同上 | **PASS**（`stopping` + `quarantined:true`、未结算；随后 `cancelled` 正常结算且标志消失） |
| L6 行为（独立脚本） | 同上，`maxRecords: 1` | **PASS**（`_store.size == 1`，旧 id 报 `unknown job`） |
| Rust 静态检查 | 括号配平 + `grep` 核对类型/常量/可见性/字段名 | 与基线一致，无新增不平衡；见 §4.2 |
| Rust 编译 / `cargo test --workspace --offline` | — | **未执行**（无 Rust 工具链） |
| Windows 验收 `tools/run-gates.mjs` | — | **未执行**（无 Windows） |

### 4.1 关于适配器用例的说明

`npm test` 里 112 条 skip 全部是依赖 `@deepseek-ai/dsh*` 的用例（`suiteTest` 的 skip 分支）。
为了让 A1/B1/M5/L6 这些**适配器逻辑**真正跑起来，我用 `/tmp` 下的独立脚本直接实例化
`WinJobdRegistry`（`DSH_JOBS_SEAM_URL` 指向 `test/harness-stub.mjs`，假 `ctx` 提供 `effect`，传输层用
仓库自带的 `FakeSidecar`），复现了同样场景。这是**实跑**，但不是 `node --test` 的形式；提交里的测试
仍是权威用例，需要在装有宿主的机器上跑一次。

### 4.2 Rust 侧只做了静态核对

无工具链，因此逐项核对了会被编译器检查的东西：`Handle::raw() -> isize` 与 `[i64; 3]`、
`JobObject::extended_limit()` 返回的 `JOBOBJECT_EXTENDED_LIMIT_INFORMATION.BasicLimitInformation.LimitFlags`
字段名、`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` 常量、`Handle` 是 `Copy`、`filter_stdio(&[i64;3])` /
`job_list_for(i64)` 的签名、`spawn_options_for` 用到的 `SpawnOptions` 字段、`LogSink::start` 的
`OwnedHandle/&Path/u64/Sender<LogEvent>`、`SpawnedProcess: Debug`（手写 impl）、`environment_block` 返回
`EnvironmentBlock`、`Transition` 的 22 处缺失字面量现已全部初始化（并用花括号配对脚本逐个核对过）。
**这不等于编译通过。**

## 5. 契约影响

- **未改名、未改错误码、未改状态**。`docs/CONTRACT_V1.md` 新增/增补均在 §10 "additive surface"：
  - `query_health.fencing_token`（可选，缺省不序列化）
  - `attach_events.session_id`（可选）
  - `write_stdin` 的 `-32005` 触发条件（改为认 `failure_class = "quota"`）与 ConPTY-only 说明
  - 会话作用域统一、`log_path` 唯一
  - `stop_job.active_processes_after: null` 的语义（未观测）
  - 「force wins」澄清为**只指跳过 fencing CAS**，不指改写已结算行
- **需要评审确认的一处类型变更**：`StopJobResult.active_processes_after` 由 `u32` 改为 `Option<u32>`
  （JSON 里变成 `null`）。理由见 B3：`0` 是契约要的「树已清空」证据，没采样就不能写 0。数值形态不变，
  客户端读 `=== 0` 的判定（`tools/gate-client.mjs` 的 G2/G3 检查）仍成立。
- 适配器侧为镜像语义（`quarantined`、`maxRecords`）新增的配置与视图字段都在 `README.md` 的
  「Deviations from the seam」与配置表登记。

## 6. 残余与未验证项

### 6.1 必须在 Windows 10/11 x64 上补跑（本环境无法执行）

1. `cargo build --workspace --offline` 与 `cargo test --workspace --offline`（**基线在 main 上是编译失败
   的，先确认整体能编过**）。
2. `cargo test -p jobd-proto`：`query_health_fencing_token_is_additive_to_v1`、
   `stop_job_result_distinguishes_zero_from_unproven`。
3. `cargo test -p dsh-win-jobd --lib`：`a_late_forced_stop_cannot_rewrite_a_settled_row`（B2）、
   `stop_without_a_runtime_refuses_the_spawn_window_and_quarantines_a_restart_survivor`（H2 + B3 断言）。
4. `cargo test -p dsh-win-jobd --test watchdog_surface`（L3 改写后的配额用例、B4 反例、M3 上限、L9 detail）。
5. `cargo test -p win-broker`：`the_managed_job_is_kill_on_close`、`the_spawn_options_carry_parent_process_and_job_list`、
   `a_duplicated_handle_is_closed_by_the_close_source_path`、`tests/broker_worker.rs` 的 parent pid 断言。
   注意 `tests/broker_worker.rs` 的 parent 断言依赖 sleeper 存活（300 ms），若在极慢机器上偶发失败，
   把 sleeper 时长调大即可。
6. `node tools/run-gates.mjs --exe target/release/dsh-win-jobd.exe`（G1–G12）。
7. Ctrl-C 处理链（L5）：需要在真实控制台按 Ctrl-C，确认 sidecar 走干净关停；Ctrl-C 到 helper broker 时
   确认它不被带走。

### 6.2 已知的行为取舍（不是缺陷，但需要知情）

- **L9 选择「显式声明 ConPTY-only」而不是「pipe 模式保留可写 stdin」**：后者要把 stdin 句柄从 broker
  传回 runtime/registry，属跨层新能力，无 Windows 无法验证，风险高于收益。当前 pipe 作业的 `write_stdin`
  稳定返回 `-32004` 且 detail 说明原因。
- **B4 的取舍**：配额判定改为只认 `failure_class = "quota"`。理论窗口：`record_output` 与 `stopping`
  之间（微秒级）若正好有人 `write_stdin`，会得到 `-32004` 而不是 `-32005`。这是「宁可少报也不误报」
  的选择，已在契约 §10 写明。
- **M3 的 24h 上限**是策略值（`MAX_MONITOR_TIMEOUT_MS`），如需更长需显式修改并同步契约。
- **L6 的 `maxRecords=256`** 是默认值；被淘汰的 id 对 `get`/`read` 表现为 `unknown job`，与 `remove()`
  一致，但会丢掉该记录的历史视图（日志文件仍在磁盘上）。

### 6.3 未做的事

- 未合并 `fix/high-risk-stop-settlement`，未改 `main`，未推送（本环境也无推送凭据）。
- 未移植 1487681 对根 `README.md` / `docs/HANDOVER.md` / `docs/UPSTREAM_DISCUSSION_9515_RFC.md` 的改动
  （那是旧内容回退，不是修复）。
- 未处理第二轮清单之外的新发现问题（例：`_drain` 对刚结算的记录仍会多发一次 `query_health`，属浪费
  而非缺陷；`MAX_EXCERPT_CHARS` 截断策略未复核）。如需要可另开清单。

## 7. 复现与自证

```sh
cd /workspace/dsh-win-jobd-tdi65kw8
git log --oneline origin/main..fix/main-audit-2026-12-19     # 14 个提交
cd packages/dsh-win-jobd && npm test                          # 171 / pass 59 / fail 0 / skipped 112
cd ../.. && node scripts/privacy-audit.mjs                    # 0 hits / 162 files
```

A1/B1 的修复前对照（可选，需要 git worktree）：

```sh
git worktree add /tmp/prev 072b31a   # A1 已修、B1 未修
# 用 /tmp 下的独立脚本指向 /tmp/prev 跑同一场景 → 等 stopping 超时（修复前），当前分支 PASS
git worktree remove --force /tmp/prev
```

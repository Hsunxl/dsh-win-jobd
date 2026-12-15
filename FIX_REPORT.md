# dsh-win-jobd 审查修复报告（M2–M5、L1–L9、待确认 1–5）

- 仓库：`/workspace/dsh-win-jobd-tdi65kw8`（https://github.com/Hsunxl/dsh-win-jobd，默认分支 `main`）
- 分支：`fix/high-risk-stop-settlement`（未碰 `main`、未推送、未改原始仓库）
- 已有提交：`ff3e3dc`（H1/H2）、`3b30f8b`（M1）
- 本次提交范围：`3b30f8b..d2f13ff`，18 项，每项一个 commit，message 带编号
- 环境：Linux，**无 Rust 工具链、无 Windows**；Node.js v22.23.4。Rust 侧只做静态检查（括号配平、grep 审计、契约核对），**未编译、未跑 Windows 验收**；JS 侧 `npm test` 与隐私扫描已实际执行。

---

## 0. 验证命令与真实结果

| 验证 | 命令 | 结果 |
| --- | --- | --- |
| JS 单元测试（每项改动后都跑） | `cd packages/dsh-win-jobd && npm test` | **fail 0 / skipped 110**（L7 之前是 6 个 suite 报 `Cannot find module` 假失败；见 L7） |
| JS 语法检查 | `node --check src/registry.mjs src/transport.mjs src/launch.mjs test/*.test.mjs` | 通过 |
| 隐私扫描（每项改动后都跑） | `node scripts/privacy-audit.mjs` | **0 hits / 160 files** |
| Rust 静态检查 | awk 括号配平 + `grep` 审计（`CREATE_NO_WINDOW`、`iocp_wait`、`attach_events`、`bind_text` 等） | 与改动前基线一致，无未闭合块 |
| Rust 编译 / `cargo test --workspace --offline` | — | **未执行**（本沙箱无 Rust 工具链） |
| Windows 验收 `tools/run-gates.mjs` | — | **未执行**（无 Windows 10/11 x64） |

---

## 1. 逐项记录

### M2 — 超时定时器保活
- 状态：完成，`779dd07`
- 改动：`packages/dsh-win-jobd/src/{transport.mjs,registry.mjs,launch.mjs}`、`docs/EVENT_STREAM.md`
- 内容：删除 `transport.mjs` RPC 超时与 `registry.mjs` `wait()` 超时上的 `timer.unref?.()`（等待中的调用必须有存活的定时器，否则进程可在未收到应答/未超时前退出）；`launch.mjs:143` 的优雅停止窗口同样改为保活（子进程忽略 SIGTERM 时这是唯一能让 stop 结算的引用）；`launch.mjs:88` 的启动横幅兜底**保留 unref**——已评估：spawned ChildProcess 句柄本身维持事件循环，且 `finish()` 会清掉该定时器，改为保活没有收益。pump interval（`registry.mjs` 的 150 ms 轮询）按要求保留 unref。
- 验证：`npm test` fail 0；文档同步说明“只有 pump 轮询定时器 unref”。

### M3 — `monitor_job` 超时上界与 checked_add
- 状态：完成，`2e9e3ca`
- 改动：`crates/dsh-win-jobd/src/watchdog.rs`、`crates/dsh-win-jobd/tests/watchdog_surface.rs`
- 内容：新增 `MAX_MONITOR_TIMEOUT_MS = 24h`；超过上限或 `Instant::now().checked_add()` 溢出均返回 `ERR_INVALID_REQUEST`（-32600），不再可能 panic；deadline 计算移出循环前。补集成断言：`timeout_ms = u64::MAX` → -32600。
- 未验证：Windows 编译与 `cargo test`。

### M4 — fencing token 随 `query_health` 刷新 + 判决复用 CAS 重试
- 状态：完成，`a8f8540`
- 改动：`crates/jobd-proto/src/types.rs`、`crates/dsh-win-jobd/src/lifecycle.rs`、`packages/dsh-win-jobd/src/registry.mjs`、`packages/dsh-win-jobd/test/wave2.test.mjs`、`docs/CONTRACT_V1.md`
- 内容：
  - `QueryHealthResult` 增加**可选** `fencing_token: Option<u64>`（`#[serde(default, skip_serializing_if = "Option::is_none")]`），v1 报文不携带该键也能解析，属于**additive**。
  - `lifecycle::query_health` 填该字段（记录合并后再读一次最新 token）。
  - 适配器：新增 `_adoptHealthToken()`，`health()` 与 `_drain()` 都采用 `Math.max` 前进；`_applyVerdict()` 在 `-32009` 时用拒绝里的 `current_fencing_token` 重试，最多 `CHECKIN_ATTEMPTS` 次（对齐 `_setCheckin` / `_renew`）。**调用方自带 `expectedFencingToken` 时不重试**，拒绝原样上抛（它指定的是自己的判断，静默换 token 等于替它做决定）——该保真语义写进 JSDoc 与 README/CONTRACT §10。
  - 测试：proto 单测（v1 报文解码、缺省不序列化、带值往返）；wave2 三条（health 刷新 token 后判决引用新值、票据过期自动重试一次成功、显式 token 仍上抛）。
- 契约影响：仅在 §10“additive surface”新增可选字段，未改名/改码/改状态。

### M5 — `uncertain` 按契约保持非终态
- 状态：完成，`8467dee`
- 改动：`packages/dsh-win-jobd/src/registry.mjs`、`packages/dsh-win-jobd/test/registry.test.mjs`、`packages/dsh-win-jobd/README.md`
- 内容：`seamStatusFor(uncertain)` 由 `failed` 改为 `stopping`（contract §6 的隔离态非终态）；`_applyWireState` 维护 `record.quarantined`，不再伪造 `failed` detail；`_settle` 清除该标志；`_view` 输出 `quarantined: true`；等 sidecar 真正报 `completed/failed/cancelled` 才 `_settle`。README 增加第 4 条偏差说明；测试覆盖“投影为 stopping + quarantined + 未结算 → 随后 cancelled 正常结算且标志消失”。

### L1 — `CREATE_NO_WINDOW` 文档纠正
- 状态：完成，`bf89c51`
- 改动：`crates/win-broker/src/spawn.rs`、`crates/win-broker/README.md`
- 内容：`CONHOST_IN_JOB_NOTE` 与顶部文档改为“该旗标**不在**默认 pipe 旗标里，只有调用方显式 opt-in 时才成立”，并说明为何不加（私有控制台会吞掉 `CTRL_BREAK_EVENT`）；README 同步。单测增加两条断言：note 文本必须写明 opt-in，且 `default_creation_flags(Pipe) & CREATE_NO_WINDOW == 0`。

### L2 — 红线自查改行为断言
- 状态：完成，`d588ac4`
- 改动：`crates/win-broker/src/audit.rs`
- 内容：删除 `every_redline_guard_is_present_in_the_source_it_belongs_to`（纯 `contains` 断言，注释即可满足，L1 正是这样漏过的），替换为三条行为测试：
  1. `the_spawn_guards_hold_in_the_values_actually_passed`：读取 `default_creation_flags(Pipe/Conpty)` 的**返回值**断言无 `CREATE_SUSPENDED`/无 `CREATE_NO_WINDOW`、pipe 有 `CREATE_NEW_PROCESS_GROUP`；`conpty_creation_flags()` 与之一致；`CONPTY_INTERRUPT_BYTE == 0x03`；`spawn_with_flags` 对 `CREATE_SUSPENDED`、对 ConPTY 走 pipe 入口分别返回 `InvalidRequest`（在触达 `CreateProcessW` 前拒绝）。
  2. `the_broker_guards_hold_in_the_plans_it_builds`：`filter_stdio` 过滤空/伪/重复句柄、`job_list_for` 拒绝伪句柄、`plan_request` 强制 `EXTENDED_STARTUPINFO_PRESENT` 并拒绝 `CREATE_SUSPENDED`。
  3. `the_log_file_stays_readable_while_the_sink_writes_it`：真实 `LogSink` 持有写句柄时用 `std::fs::read_to_string` 读回内容，直接验证 share mode。
  仅剩的“负向”检查（broker/logsink 不得创建 Job）改为读取**去注释后**源码，注释不能使其通过。
- 未验证：Windows 编译/运行。

### L3 — `ERR_OUTPUT_QUOTA(-32005)` 真实发射
- 状态：完成，`27736e9`（选择“按契约发射”，未走“标注保留不返回”）
- 改动：`crates/dsh-win-jobd/src/watchdog.rs`、`tests/watchdog_surface.rs`、`docs/CONTRACT_V1.md`、`packages/dsh-win-jobd/README.md`
- 内容：`write_stdin` 在**终态/状态拒绝之前**判定配额（`failure_class == "quota"` 或 `output_bytes_cap > 0 && written >= cap`），返回 `ERR_OUTPUT_QUOTA` 并带 detail；顺带解决“作业已因配额被强制 stop，调用方只能看到泛化 `ERR_INVALID_STATE`”的问题。**配额事件 `quota_exceeded` 与强制 stop 语义完全未改**；`read_output` 仍可读取被截断的日志。
- 契约影响：未新增名字/状态，只是让已定义的 -32005 真正可见（写进 §10）。
- 未验证：Windows 集成测试（新增 `write_stdin_on_a_quota_hit_job_reports_the_output_quota_code`）。

### L4 — `uncertain` 事件 payload 的 fencing token
- 状态：完成，`bcd8bb2`
- 改动：`crates/dsh-win-jobd/src/stop.rs`、`crates/dsh-win-jobd/src/registry.rs`
- 内容：payload 改用 `stopping.fencing_token + 1`（该 transition 同事务 `bump_fencing_token: true`，恒 +1），消费者按 payload 发 CAS 不会再必然 -32009。补 registry 单测钉住“一次 bump 恰好 +1，且事件顶层 token 等于新值”这一前置不变式。

### L5 — Ctrl-C 处理链
- 状态：完成，`e51c4ac`
- 改动：`crates/dsh-win-jobd/src/main.rs`、`crates/dsh-win-jobd/src/stop.rs`、`crates/dsh-win-jobd/README.md`
- 内容：删除 sidecar 里后注册的 `stop::install_ctrl_handler()`（LIFO 下它先运行、对 C/BREAK 返回 TRUE，链被截断，主处理器永不执行，Ctrl-C 被静默吞掉）；`console_ctrl_handler` 改为仅 C/BREAK 置位并返回 TRUE，CLOSE/LOGOFF/SHUTDOWN 返回 FALSE 交回默认处理；`ignore_ctrl_handler` 与 `install_ctrl_handler` 的文档改写为“给必须存活的 helper broker 子进程用，sidecar 自己不要装”。README 同步。
- 未验证：Windows 下 Ctrl-C 实测。

### L6 — `_store` 终态淘汰
- 状态：完成，`f6b75f2`
- 改动：`packages/dsh-win-jobd/src/registry.mjs`、`test/registry.test.mjs`、`README.md`
- 内容：新增配置 `maxRecords`（默认 256，`0` 关闭，负数/非整数在校验期拒绝）；`_settle` 后调用 `_evictSettledRecords()`，按插入顺序淘汰最旧的**终态**记录（运行中的作业永不淘汰），同时清理 pending notice / waiters / `sidecarId` 索引。测试：`maxRecords: 1` 下两个作业依次结算，只保留最新一条，旧 id 变成 `unknown job`。

### L7 — 测试脚本 / 夹具宿主路径 / 隐私规则
- 状态：完成，`d74b8f7`
- 改动：`packages/dsh-win-jobd/package.json`、`test/_fixture.mjs`、`test/harness-stub.mjs`（新增）、6 个依赖 harness 的测试文件、`scripts/privacy-audit.mjs`、`tools/host-context/{host-stack.mjs,check-route.mjs}`、`docs/HOST_CONTEXT_VERIFICATION.md`、`README.md`
- 内容：
  1. `"test": "node --test test/*.test.mjs"`（`node --test test/` 在 Node 22 会 `Cannot find module`）。
  2. `_fixture.mjs` 不再硬编码 `D:/lib/nodejs/...`：解析顺序 `DSH_INSTALL_ROOT` → `createRequire().resolve('@deepseek-ai/dsh/package.json')` → 从测试目录/`cwd` 向上找 `node_modules/@deepseek-ai/dsh`；找不到时 `packageUrl()` 返回 `harness-stub.mjs`，`suiteTest()` 把每个用例注册成 `skip`（**缺失即跳过，不再假失败**）。
  3. 隐私规则新增 `INSTALL_ROOT_PATH`：`D:/…/node_modules/` 这类**机器相关的绝对安装根**会被判命中（用临时探针文件验证过能抓到），并且不会误伤 `**/node_modules/` glob 和正文里的 `node_modules`；`.md` 豁免（文档引用路径属示例/证据）。
  4. 新规则一上线就暴露了同类的既有硬编码：`tools/host-context/host-stack.mjs`、`check-route.mjs` 的 `DEFAULT_INSTALL_ROOT`，改为 env → Node 解析，无硬编码默认值；`docs/HOST_CONTEXT_VERIFICATION.md` 对应描述同步。
- 结果：`npm test` → fail 0 / skipped 110；`privacy-audit` → 0 hits（160 文件）。

### L8 — pump 轮询与索引
- 状态：完成，`bdbce76`
- 改动：`packages/dsh-win-jobd/src/registry.mjs`、`docs/EVENT_STREAM.md`
- 内容：新增 `_bySidecarId: Map<sidecarId, record>`，事件回放与 `list_jobs` 归属查找由 O(n) 扫描改为 O(1)，`remove()`/淘汰时同步清理。pump 每 tick 先按 owner 桶发一次 `list_jobs`，得到 `sidecarId → output_bytes_written`，只有计数前进（或列表失败/行缺失时降级为全读）的作业才发 `read_output`；`query_health` 仍每 tick 采样，保证租约续期与 progress 语义不变。语义增量：quiet 作业的状态现在由 `query_health.health.state` 驱动（不读日志时也必须能观察到状态迁移），已在文档写明。

### L9 — pipe 模式 stdin 语义
- 状态：完成，`8f42486`（选择“产品面显式声明 ConPTY-only”）
- 改动：`crates/dsh-win-jobd/src/watchdog.rs`、`tests/watchdog_surface.rs`、`crates/win-broker/src/spawn.rs`、`docs/CONTRACT_V1.md`、`packages/dsh-win-jobd/README.md`、`src/registry.mjs`
- 内容：pipe 模式在 spawn 时即关闭 stdin 写端（`spawn_atomic`），交互写入本就不可能。`write_stdin` 对 `mode == pipe` 显式返回 `ERR_INVALID_STATE`，detail 写明“pipe 模式 stdin 在 spawn 时关闭，交互输入需要 ConPTY 作业”，不再谎称“stdin pipe 消失”；错误码不变。契约 §10、win-broker `spawn_atomic` 文档、适配器 README 与 `writeStdin` JSDoc 同步。集成测试断言 detail 含 `pipe mode` 与 `ConPTY`。
- 说明：未选择“pipe 模式保留可写 stdin”——那需要把 stdin 句柄从 broker 一路传回 runtime/registry，属跨层新能力，且在无 Windows 环境无法验证，风险高于收益。

### 待确认 1 — 会话授权统一
- 状态：完成，`0a39d4e`
- 改动：`crates/jobd-proto/src/types.rs`、`crates/dsh-win-jobd/src/{registry.rs,dispatch.rs}`、`docs/CONTRACT_V1.md`、`packages/dsh-win-jobd/README.md`
- 推理与实现：三条读方法用**同一条规则**——`session_id` 可选，给了就按其过滤，不给就是运维视角。`list_jobs` 原本已过滤；`read_output` 原本在给了 `session_id` 时校验归属（保持 `ERR_JOB_NOT_FOUND`，补文档）；`attach_events` 新增**可选** `session_id`（additive），在 SQL 层 `JOIN jobs` 过滤，并且 `earliest_seq/latest_seq/truncated` 也按同一会话计算，避免分页语义被打乱。`Registry::attach_events(2 args)` 保留（既有无参调用点全部不变），新增 `attach_events_for(3 args)` 供 dispatch 使用。
- 测试：registry 单测——本会话能看到自己的事件且 `latest_seq` 一致，别的会话得到空页且两端皆 `None`，两参形式仍是全量。
- 契约冲突：无（仅新增可选参数与 §10 说明）。

### 待确认 2 — stop 阶段 2 命名与注释
- 状态：完成，`ee9f6a6`
- 改动：`crates/dsh-win-jobd/src/stop.rs`、`crates/jobd-proto/src/types.rs`、`crates/dsh-win-jobd/README.md`、`tools/mock-sidecar.mjs`
- 内容：如实描述为“轮询 `ActiveProcesses`”，阶段名 `iocp_wait` → `active_process_zero`（契约未冻结阶段字符串；README 阶梯与 StopStage 文档、mock 同步），模块注释改为“完成端口包只是 hub 的唤醒提示，本阶段等的是计数器”。**R2 红线（不等待 Job 句柄）本身未改**。

### 待确认 3 — broker 控制管道 SDDL 与句柄校验
- 状态：完成，`ee673e0`
- 改动：`crates/win-broker/src/broker.rs`、`crates/win-broker/src/audit.rs`、`crates/win-ffi/src/sys.rs`、`crates/win-broker/README.md`
- 内容：`serve_control_pipe` 用与主管道相同的 `D:P(A;;GA;;;OW)(A;;GA;;;SY)`（`SecurityDescriptor::from_sddl` + `attributes(false)`）创建控制管道，不再落到创建者默认 DACL。新增 `sys::GetHandleInformation` 绑定与 `sys::handle_is_open()`；`plan_request` 对每个非哨兵 stdio 值与非零 `job_handle` 校验“是否为本进程打开的句柄”，不是则 `InvalidRequest`，不再把伪造整数送进 `HANDLE_LIST`/`AssignProcessToJobObject` 才晚失败。
- 测试更新：`audit.rs` 与 `broker.rs` 的计划测试改用真实管道句柄，并新增“伪造 `[1,2,3]` 必须被拒”的断言。
- 未验证：Windows 编译与运行（新 FFI 绑定未经编译验证，签名按 `GetHandleInformation(HANDLE, LPDWORD) -> BOOL` 编写）。

### 待确认 4 — `log_path` 唯一
- 状态：完成，`eed140c`
- 改动：`crates/dsh-win-jobd/src/registry.rs`、`docs/CONTRACT_V1.md`、`packages/dsh-win-jobd/README.md`
- 推理与实现：选择“拒绝重复”而非“按 job 分目录”（后者要改适配器生成规则与既有目录布局，属产品行为变更）。`insert_job` 在同一事务内先 `SELECT job_id FROM jobs WHERE log_path = ?`，命中则 `ERR_INVALID_REQUEST` 并指出占用者；事务边界保证两个并发 start 不能都通过。
- 测试：registry 单测——第二个作业被拒、错误明细含 `log_path` 与占用者、行未写入。

### 待确认 5 — `record_output` / `record_health` 事务与终态守卫
- 状态：完成，`d2f13ff`
- 改动：`crates/dsh-win-jobd/src/registry.rs`、`crates/dsh-win-jobd/src/lifecycle.rs`、`docs/CONTRACT_V1.md`
- 推理与实现：两者不是 `Transition`，因此用“同事务内 `fetch_job` + 终态判断 + 单条 UPDATE”实现守卫（单写线程 + `BEGIN IMMEDIATE` 已提供串行化，等价于一次状态 CAS）；行不存在返回 `NotFound`（原来是静默 0 行更新）。`lifecycle::query_health` 对已结算行**跳过**写库而不是把只读问题变成错误。
- 测试：registry 单测——结算后 `record_output`/`record_health` 均返回 `InvalidState`，且 `output_bytes_written` 未被改写。
- 未验证：Windows 编译；`probe_loop` 的调用点本身已忽略错误（`let _ =`），语义安全但未实测。

---

## 2. 契约（CONTRACT_V1）影响单列

`docs/CONTRACT_V1.md` 只在末尾新增 **§10 “Review-fix additive surface”**，未改动任何既有方法名、错误码数值/名字、状态名、列名或 §6 语义：

| 变更 | 性质 | 兼容性 |
| --- | --- | --- |
| `query_health` 结果新增可选 `fencing_token` | additive 字段（缺省不序列化） | 旧客户端忽略；旧 daemon 不返回时新适配器照常工作 |
| `attach_events` 参数新增可选 `session_id` | additive 参数 | 不传即原行为（运维视角） |
| `write_stdin` 对配额作业返回已定义的 `ERR_OUTPUT_QUOTA` | 让既有错误码可见 | 码值/名字不变；只是从泛化 `ERR_INVALID_STATE` 变具体 |
| `write_stdin` 明确 ConPTY-only | 语义收窄 + detail 文案 | 码不变；pipe 模式原本也不可能写入 |
| `start_job` 拒绝重复 `log_path` | 新增拒绝条件 | 复用 `ERR_INVALID_REQUEST` |
| `StopStage.stage` 由 `iocp_wait` 改为 `active_process_zero` | 非冻结标签 | 契约未定义该字符串；README/StopStage 文档/mock 已同步 |

**需要上游确认的一处**：`StopStage.stage` 若被外部消费端当枚举使用，字符串改名会破坏它们；如需绝对保守，可回退为保留 `iocp_wait` 名字、只保留注释修正（已在代码注释里如实描述轮询）。本报告建议保留新名（它与 `signal`/`sweep_and_gate` 同层、语义自解释），但这是本次唯一“改动可见字符串”的地方。

---

## 3. 未解决 / 未验证事项

1. **Rust 全部未编译**：本沙箱无 Rust 工具链，`cargo test --workspace --offline` 无法执行。以下改动需 Windows 复核：M3、M4（proto + lifecycle）、L2、L3、L4、L5、待确认 1/2/3/4/5。其中风险最高的是：
   - `win-ffi` 新增 `GetHandleInformation` 绑定（符号名/ABI 需编译确认）；
   - `Registry::insert_job`/`record_*` 改为 `in_transaction` 闭包（借用与 `?` 传播需编译确认）；
   - `events_since_for` 的 `JOIN` SQL 与 `bind_text` 参数序号。
2. **Windows 验收未跑**：`node tools/run-gates.mjs --exe target/release/dsh-win-jobd.exe` 未执行；新增/修改的集成断言（M3 上限、L3 配额、L9 pipe detail）只在源码层面完成。
3. **JS 侧 110 个用例被 skip**：本机无 `@deepseek-ai/dsh` 安装。L7 之后这些用例由“假失败”变为“显式跳过”，一旦在有 harness 的机器上（`DSH_INSTALL_ROOT` 或正常 `node_modules`）运行即会真正执行；本次新增的 M4/M5/L6/L8 相关断言都在这批用例里，因此**其逻辑未在本沙箱实跑**。
4. **L8 的语义增量**：quiet 作业不再发 `read_output`，状态改由 `query_health.state` 驱动。逻辑上覆盖了原有信息源，但需要在 Windows 真机跑一次 `event-stream` / gate G2 确认没有可观察差异。
5. **L5**：Ctrl-C 干净关停只做了静态修正，需在 Windows 控制台按一次 Ctrl-C 验证 `begin_shutdown` 确实执行。
6. **待确认 3**：`plan_request` 现在会对 stdio 句柄做内核查询，理论上多一次 `GetHandleInformation` 开销；真实 spawn 路径未实测。

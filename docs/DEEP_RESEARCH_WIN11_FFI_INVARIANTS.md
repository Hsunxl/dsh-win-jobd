# Windows 11 FFI invariants (archived research input)

> Provenance: this is the deep-research brief that framed wave 1, archived verbatim (no edits to the
> findings) so the contract decisions in `CONTRACT_V1.md` stay traceable. It is *input*, not proof:
> where this repository has its own measurement, the measurement wins.
>
> Superseded or narrowed by local evidence:
>
> - raw-dylib builds here without MSVC (`link-self-contained=yes` + llvm-mingw dlltool): see
>   `.cargo/config.toml` and the `winsqlite3` link in `win-ffi`.
> - ConPTY children do run on 10.0.26300.10251: `crates/win-broker/tests/conpty_live.rs` proves
>   console output plus a `0x03` stop. The two shape rules that made it work (`hPC` by value,
>   `STARTF_USESTDHANDLES` with three null handles) came out of that test, not out of this brief.
> - Job fencing is still IOCP-notification based plus member snapshots; the handle-wait fence
>   described below is *not* implemented yet and is tracked as a wave-2 item.

---
Windows 11 x64（Build 26100/26300）进程外 Rust 作业治理 Sidecar 内核与 FFI 不变量验证

针对 Windows 11 x64（24H2/26H2，Build 26100/26300）上构建进程外 Rust 作业治理 Sidecar 的 3 项核心不变量，验证结论如下：第一，在 CreateProcessW 中同时传入 PARENT_PROCESS、HANDLE_LIST、JOB_LIST 与 PSEUDOCONSOLE 时，四者在属性列表结构上可共存于同一个 InitializeProcThreadAttributeList(count=4)（x64 占 120 字节），其中 HANDLE_LIST 必须在 hBroker（有效父进程）句柄表中解析，而 JOB_LIST 按 NT 进程创建上下文及工程实践由调用方（Sidecar）句柄表解析（需注意微软公开文档未对该组合的句柄表归属作出明文契约）；CreatePseudoConsole 派生的 conhost.exe 属于 Sidecar 子进程并位于目标 hJob 之外，在 Build 26100+ 应采用“创建后即调用 ReleasePseudoConsole → SRW 锁封口 → ActiveProcessLimit=0 → 迭代终结并等待成员进程句柄发信号 → 读线程排空至 ERROR_BROKEN_PIPE → 非读线程调用非阻塞 ClosePseudoConsole → 最后关闭 hJob”的无死锁销毁顺序。第二，存在编译期硬阻塞：截至 2026 年末（在 2026 年 11 月发布的 rustc 1.100.1 上依然复现），纯 rustup 的 x86_64-pc-windows-gnu 目标配合 -C link-self-contained=yes 无法直接编译任何 kind = "raw-dylib"（因内置 dlltool.exe 不在 PATH 且缺失 as.exe 导致 CreateProcess 失败），无 MSVC 环境下对 winsqlite3.dll 应改为 LoadLibraryW/LoadLibraryExW + GetProcAddress 运行时解析或显式指定 -C dlltool=llvm-dlltool.exe；运行时 x64 下 extern "C" 与 extern "system" ABI 完全等价，微软版 winsqlite3.dll 内置 THREADSAFE=1（Serialized）且原生支持 WAL + synchronous=NORMAL。第三，NtQueryInformationProcess 信息类 92（ProcessSequenceNumber）输出精确为 8 字节 u64（ULONGLONG），最低权限为 PROCESS_QUERY_LIMITED_INFORMATION（0x1000）；对已终止进程的未关闭句柄，虽从 EPROCESS.SequenceNumber 内联标量架构高度预期其返回 STATUS_SUCCESS（0x00000000），但微软与社区逆向文档均未给出 Build 26100+ 退出态返回码的直接确认，工程上必须坚持“创建即采集并持久化”并在目标 Build 的 CI 中实测锁定。

不变量编号

核心验证结论

关键风险 / 阻塞项

推荐工程落点

1. 四属性与 ConPTY/Job 销毁

count=4 列表占 120 B；HANDLE_LIST 在 hBroker 解析，JOB_LIST 按内核上下文由 Sidecar 解析；conhost.exe 位于 hJob 之外

PARENT_PROCESS + JOB_LIST 句柄表归属与 PARENT_PROCESS + PSEUDOCONSOLE 跨进程 ConDrv 复制均无公开文档契约；Build 26200 实测 ActiveProcesses==0 早于进程句柄发信号；IOCP 通知不保证送达

hBroker 持有 PROCESS_CREATE_PROCESS | PROCESS_DUP_HANDLE（0x00C0）；启动即 ReleasePseudoConsole；以句柄等待 + 计数循环替代 IOCP 栅栏

2. GNU raw-dylib 与 winsqlite3.dll

纯 self-contained 下 raw-dylib 不可用（rust#103939 / #128944 未修复）；x64 下 extern "C" 与 "system" 同 ABI；内置 THREADSAFE=1 且支持 WAL

2026-01 累积更新将 Win11 winsqlite3.dll 由 3.43.2.0 升至 3.51.1.0（尚未含 3.51.3 WAL-reset 修复）；缺失 unlock_notify / preupdate / session / stmt_scanstatus 等符号

改用 LoadLibraryW/LoadLibraryExW（显式锁定 System32）+ GetProcAddress，或配 llvm-dlltool / zig dlltool；核心绑定收敛至 10586–18362 稳定导出

3. NtQueryInformationProcess(92)

精确输出 u64（8 字节）；缓冲长度不符返 0xC0000004；最低权限 0x1000

公开文档未确认 Build 26100+ 查询已终止句柄是否绕过 RundownProtect（即返 0x00000000 还是 0xC000010A）

CreateProcessW 返回后立即采集并入库 (pid, seq, create_time)；事后查询须容错 0xC000010A 并以 CI 实测锁定基线

1. 进程创建属性组合、句柄表解析域与 ConPTY/Job 无死锁销毁

1.1 四属性共存性、句柄表归属与 x64 结构体精确布局

在 CreateProcessW（底层经 KernelBase!CreateProcessInternalW 进入 ntdll!NtCreateUserProcess）中，属性列表 PROC_THREAD_ATTRIBUTE_LIST 以 32 位位掩码 PresentFlags（按属性常量低 16 位序号置位）配合连续条目数组组织。请求组合的 4 个属性序号依次为 0（PARENT_PROCESS）、2（HANDLE_LIST）、13（JOB_LIST）与 22（PSEUDOCONSOLE），位掩码互不冲突（历史 Windows 10 逆向实现中属性数上限校验为 0x1B 即 27），因此在数据结构层面可以在同一个 InitializeProcThreadAttributeList(NULL, 4, 0, &size) 列表中并存。首次探测调用传入 lpAttributeList = NULL 时返回 FALSE、GetLastError() == ERROR_INSUFFICIENT_BUFFER，并在 x64 下写回精确字节数 24 * (4 + 1) = 120 字节（0x78）；若 dwFlags != 0 或计数越界则返回 ERROR_INVALID_PARAMETER（87）。

在句柄表解析归属上，JOB_LIST 与 HANDLE_LIST 存在根本分歧。对于 PROC_THREAD_ATTRIBUTE_JOB_LIST（0x0002000D），CreateProcessInternalW 将其映射为原生 PS_ATTRIBUTE_JOB_LIST（0x00020013，PsAttributeJobList = 19）。尽管微软公开文档及官方 Q&A 未对 JOB_LIST 的最小访问掩码、多作业失败回滚语义以及与 PARENT_PROCESS 联用时的句柄表归属作出明文契约（仅确认 CreateJobObjectW(NULL, NULL) 返回的 JOB_OBJECT_ALL_ACCESS 句柄在权限上充分），但结合 NtCreateUserProcess / PspBuildCreateProcessContext 在调用方线程上下文捕获输入句柄（如 ParentProcess、Token、DebugObjectHandle）的内核机制，以及主流沙箱与 windows-spawn 等进程创建实现（仅将待继承资源复制到替代父进程，而始终保持 Job 句柄由调用方独占且不可继承），JOB_LIST 中的 hJob 应由调用方（Sidecar）句柄表解析而非 hBroker 的句柄表。保持 hJob 未命名、不可继承且绝不复制到 hBroker 或子进程，也是维持 JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE 崩溃兜底语义的必要条件。同时需留意隐式作业继承：PROC_THREAD_ATTRIBUTE_PARENT_PROCESS 会令子进程自动继承 hBroker 所在的 Job；若 hBroker 本身位于某个 Job 内，再通过 JOB_LIST 附加 hJob 必须满足 Windows 8+ 嵌套作业约束（同会话、相关作业均未设 UI 限制且满足层级关系），否则创建失败（常见返回 ERROR_ACCESS_DENIED = 5，若触发活动进程限额则返回 ERROR_NOT_ENOUGH_QUOTA = 1816 / STATUS_QUOTA_EXCEEDED）。

与 JOB_LIST 相反，PROC_THREAD_ATTRIBUTE_HANDLE_LIST（0x00020002） 中的句柄在内核复制继承阶段需附着到有效父进程 hBroker 的句柄表上下文（ParentProcess / ApcState）。Go 标准库 syscall/exec_windows.go、windows-spawn 文档及 Windows 进程创建分析一致确认：启用 PARENT_PROCESS 时，HANDLE_LIST 内的每一个数值句柄都必须在 hBroker 的句柄表中有效且已标记可继承。Sidecar 因此需要以 PROCESS_CREATE_PROCESS（0x0080）| PROCESS_DUP_HANDLE（0x0040）（合为 0x00C0）打开 hBroker，启动前经 DuplicateHandle(..., bInheritHandle = TRUE) 将待传递句柄复制到 hBroker，把 hBroker 侧句柄值写入 HANDLE_LIST 并传 bInheritHandles = TRUE，随后在 CreateProcessW 返回后及时清理 hBroker 中的临时副本。列表中若出现伪句柄（如 GetCurrentProcess()）、不可继承句柄或重复句柄，CreateProcessW 将以 ERROR_INVALID_PARAMETER（87）失败。

针对 PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE（0x00020016），除存在一处极易出错的 FFI 传参差异——UpdateProcThreadAttribute 的 lpValue 必须直接传入 hPC 值本身（强转为 PVOID，切勿传 &hPC），且 cbSize = sizeof(HPCON) = 8——还存在明确的跨进程未文档化边界。当 PSEUDOCONSOLE 与 HANDLE_LIST 同列且期望子进程标准流挂载到 ConPTY 时，需在 STARTUPINFOW 中置位 STARTF_USESTDHANDLES 并将 hStdInput/Output/Error 均设为 NULL（不将 stdio 放入 HANDLE_LIST），同时禁止传入 CREATE_NO_WINDOW 或 DETACHED_PROCESS。更关键的是，HPCON 在内部关联调用方句柄表中的 \Device\ConDrv\Reference、信号管道与 conhost.exe 句柄，且 HPCON 本身不可经 DuplicateHandle 复制；微软公开文档并未对“Sidecar 创建 hPC + PARENT_PROCESS = hBroker（hBroker != CurrentProcess）”场景下 CreateProcessInternalW 跨进程传递控制台连接的行为作出契约保证。若 hBroker 缺少 PROCESS_DUP_HANDLE 或跨越不同用户令牌/完整性级别，可能引发创建失败、子进程初始化崩溃（STATUS_DLL_INIT_FAILED = 0xC0000142）或 WriteConsoleInput 报拒绝访问。因此该 4 属性联合路径应在目标 Build 26100/26300 的真实令牌拓扑中做启动冒烟验证，跨完整性级别场景建议改由 hBroker 侧创建 ConPTY 或由 Sidecar 中继管道 I/O。最后，传入 UpdateProcThreadAttribute 的全部 lpValue 底层存储（&hBroker、句柄数组、&hJob）必须在 DeleteProcThreadAttributeList 调用完成前保持有效且地址不变。

FFI 结构体 / 属性常量（Windows 11 x64）

精确数值 / 大小（字节）

对齐 / 关键字段偏移与约束

典型错误码与语义

STARTUPINFOW

104 B（0x68）

align=8；cb +0x00（4B 填充 +0x04），dwFlags +0x3C，cbReserved2 后 4B 填充 +0x44，hStdInput/Out/Err +0x50/+0x58/+0x60

独立使用时 cb=104

STARTUPINFOEXW

112 B（0x70）

align=8；StartupInfo.cb 须设为 112，lpAttributeList +0x68；须带 EXTENDED_STARTUPINFO_PRESENT

漏传标志将静默忽略属性列表

PROC_THREAD_ATTRIBUTE_LIST（count=4）

120 B（0x78）

头 24 B + 4 × 条目 24 B（24*(count+1)）

首次探测返 ERROR_INSUFFICIENT_BUFFER；非法计数或 dwFlags!=0 返 ERROR_INVALID_PARAMETER（87）

PS_ATTRIBUTE / PS_ATTRIBUTE_LIST（N=4）

32 B / 136 B（0x88）

TotalLength 8 B + 4 * 32 B（NT 原生 NtCreateUserProcess 布局）

指针越界或未对齐触发内核探测异常

PROC_THREAD_ATTRIBUTE_PARENT_PROCESS

0x00020000

lpValue = &hBroker，cbSize = 8；在 Sidecar 句柄表解析，须有 PROCESS_CREATE_PROCESS（0x0080）

缺权限返 ERROR_ACCESS_DENIED（5）；长度错返 ERROR_BAD_LENGTH

PROC_THREAD_ATTRIBUTE_HANDLE_LIST

0x00020002

lpValue = handles.as_ptr()，cbSize = 8 * N；在 hBroker 句柄表解析；须 bInheritHandles=TRUE

重复句柄/不可继承/伪句柄返 ERROR_INVALID_PARAMETER（87）

PROC_THREAD_ATTRIBUTE_JOB_LIST

0x0002000D（NT 0x00020013）

lpValue = &hJob，cbSize = 8 * N；按内核上下文由 Sidecar 解析；建议 JOB_OBJECT_ALL_ACCESS

嵌套冲突/跨会话返 ERROR_ACCESS_DENIED（5）；超活动进程限额返 ERROR_NOT_ENOUGH_QUOTA（1816）

PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE

0x00020016

lpValue = hPC（传值本身，非 &hPC），cbSize = 8

连接损坏致子进程启动报错 0xC0000142

JOBOBJECT_EXTENDED_LIMIT_INFORMATION

144 B（0x90）

BasicLimit 64 B（LimitFlags +0x10 + 4B 填充，ActiveProcessLimit +0x28 + 4B 填充）+ IO_COUNTERS 48 B + 4×SIZE_T 32 B

设 JOB_OBJECT_LIMIT_ACTIVE_PROCESS（0x00000008）且 ActiveProcessLimit=0 后，新关联报 ERROR_NOT_ENOUGH_QUOTA（1816）

JOBOBJECT_BASIC_ACCOUNTING_INFORMATION

48 B（0x30）

align=8；TotalProcesses +0x24，ActiveProcesses（u32）+0x28

Build 26200 实测 ActiveProcesses==0 仅表终止已发出，不保证成员句柄已发信号

JOBOBJECT_ASSOCIATE_COMPLETION_PORT

16 B（0x10）

CompletionKey +0x00（8 B），CompletionPort +0x08（8 B）

不带 OVERLAPPED 缓冲，普通作业通知不保证投递

1.2 ConPTY 派生 conhost.exe 的作业归属与 Build 26100/26300 无死锁销毁序列

若 Sidecar 在调用 CreateProcessW 之前先调用 CreatePseudoConsole(size, hInRead, hOutWrite, 0, &hPC)，由此派生的 conhost.exe 保持在目标 hJob 之外。这是因为 CreatePseudoConsole 内部立即复制传入的管道句柄并以 Sidecar 自身为父进程调用 CreateProcessW 启动 conhost.exe --headless --width W --height H --signal ... --server ...，该宿主仅继承 Sidecar 自身所属的父级作业（若存在），与后续传入 PROC_THREAD_ATTRIBUTE_JOB_LIST 的单任务 hJob 无任何关联。这一点与传统 CREATE_NO_WINDOW 或 CREATE_NEW_CONSOLE 截然相反——微软 Q&A 实测表明，传统标志下系统以工作进程为父进程拉起 conhost.exe，使其自动进入工作进程的 hJob（IsProcessInJob == TRUE 且 ActiveProcesses 增至 2，同时延迟归零）。对作业治理 Sidecar 而言，让 conhost.exe 留在 hJob 之外反而是安全前提：若将其纳入同一 hJob，TerminateJobObject 不仅会截断尾部 VT 输出，还会因 conhost.exe 等待 HPCON 释放而阻塞 ActiveProcesses 归零，制造环路死锁。

在 Windows 11 24H2/26H2（Build 26100/26300）上，ConPTY 与 Job 销毁协议需要协同处理五项关键的内核与子系统行为。首先，kernel32.dll 自 Build 26100 起原生导出 ReleasePseudoConsole(HPCON)（成功返回 S_OK，无效句柄返回 E_INVALIDARG），用于放弃 Sidecar 对 HPCON 的所有权而不释放内存，从而令 conhost.exe 在最后一个工作客户端退出后自动终止并触发输出管道 ERROR_BROKEN_PIPE。其次，自 Build 26100 起 ClosePseudoConsole(HPCON) 改为立即返回（对齐 Windows Terminal PR #17704），消除了旧版 Windows 上因输出管道未排空而无限期阻塞的死锁根源；但 Build 26100 收件箱版 ConPTY 错过了 Overlapped I/O（PR #17510）合入窗口，仍要求同步管道句柄（Overlapped I/O 规划进入后续大版本如 26H2，或需自带 NuGet conpty.dll + OpenConsole.exe；且社区在 Build 26300 上仍观测到收件箱 conhost 版本为 10.0.26100.8875）。再次，微软文档明确不保证 SetInformationJobObject(ActiveProcessLimit = 0) 与并发在途的 CreateProcessW + JOB_LIST、隐式继承或 AssignProcessToJobObject 之间的串行顺序。此外，在 Windows Build 26200.9974 的 50 次测试中，调用 TerminateJobObject 返回瞬间 ActiveProcesses 即读为 0 且 JobObjectBasicProcessIdL[span_121](start_span)[span_121](end_span)ist 为空，但成员进程句柄仍处于未发信号状态（TerminateProcess 异步取消未决 I/O，真正退出前对象不发信号）。最后，JOBOBJECT_ASSOCIATE_COMPLETION_PORT 明确声明 JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO 等普通作业通知不保证送达，因此 IOCP 只能作唤醒提示，不可作唯一完成栅栏。

综合上述机制，Windows 11 Build 26100/26300 上精确的无死锁启动与销毁顺序应严格遵循以下 6 个步骤：

启动期破除 HPCON 存活环路并拉起读线程：调用 CreatePseudoConsole 后立即在 Sidecar 中关闭传给 ConPTY 的 hInRead 与 hOutWrite（内部已通过 DuplicateHandle 复制）；在 CreateProcessW 之前启动独立输出读线程持续 ReadFile(hOutRead)，防止管道缓冲区填满造成反压死锁；所有 Sidecar 发起的 CreateProcessW + JOB_LIST 均在共享读锁（AcquireSRWLockShared）下执行。CreateProcessW 成功后，立即调用经 GetProcAddress 探测得到的 ReleasePseudoConsole(hPC)。

封口在途启动（Launch Gate）：销毁启动时，控制线程置位关闭标志并获取独占写锁（AcquireSRWLockExclusive），确保 Sidecar 自身不再存在在途 CreateProcess[span_122](start_span)[span_122](end_span)W + JOB_LIST 调用。

两阶段终止 Phase 1（ActiveProcessLimit = 0 封锁新成员）：按“查询-修改-设置”模式读写 144 字节 JOBOBJECT_EXTENDED_LIMIT_INFORMATION（置位 JOB_OBJECT_LIMIT_ACTIVE_PROCESS = 0x00000008 并设 ActiveProcessLimit = 0，保留 JOB_OBJE[span_123](start_span)[span_123](end_span)CT_LIMIT_KILL_ON_JOB_CLOSE = 0x00002000，清除 JOB_OBJECT_LIMIT_BREAKAWAY_OK 与 JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK），调用 SetInformationJobObject 并回读验证生效。

两阶段终止 Phase 2（迭代终结 + 成员句柄等待，IOCP 仅作唤醒）：在带超时的排空循环中，先经 JobObjectBasicProcessIdList 枚举并打开/保留成员进程句柄（由于 TerminateJobObject 返回后会立即清空 PID 列表，须在终结前或逐句柄终止时保留句柄），再调用 TerminateJobObject(hJob, exitCode)，重复确认 JOBOBJECT_BASIC_ACCOUNTING_INFORMATION.ActiveProcesses == 0 并且等待所有保留的成员进程句柄变为发信号状态。IOCP 线程上的 JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO 仅作提前唤醒事件，不可替代上述计数重读与句柄等待。

ConPTY 管道排空与非读线程释放 HPCON：关闭输入写端 CloseHandle(hInWrite)，同时保持独立输出读线程继续读取。由于步骤 1 已执行 ReleasePseudoConsole(hPC)，当 hJob 内全部客户端彻底断开并退出后，conhost.exe 自动退出并关闭输出管道写端，促使读线程 ReadFile 返回 FALSE 且 GetLastError() == ERROR_BROKEN_PIPE。若需兼容未调 ReleasePseudoConsole 或超时兜底路径，则在非读线程上调用 ClosePseudoConsole(hPC)——Build 26100+ 会立即返回，随后等待读线程读到 ERROR_BROKEN_PIPE（超时则关闭 hOutRead 打断）；读线程退出汇合后，若此前尚未调用 ClosePseudoConsole(h[span_134](start_span)[span_134](end_span)[span_136](start_span)[span_136](end_span)PC)，务必调用一次以释放 HPCON 堆内存。

回收句柄与解绑 IOCP：依次关闭 hOutRead 及所有保留的进程/线程句柄，最后关闭 hJob（确保 KILL_ON_JOB_CLOSE 在 Sidecar 异常崩溃时作为终极内核安全网生效），随后在 IOCP 线程上注销对应 CompletionKey。

2. x86_64-pc-windows-gnu 链接系统 winsqlite3.dll 的构建与运行时不变量

2.1 raw-dylib 与 -C link-self-contained=yes 的工具链阻塞现实

在 x86_64-pc-windows-gnu 目标且无 MSVC、启用 -C link-self-contained=yes 的纯净 rustup 环境下，#[link(name = "winsqlite3", kind = "raw-dylib")] 当前无法通过编译。rust-lang/rust#103939（截至 2026 年 12 月仍处于 Open 状态，且收录了针对原生编译的重复议题 #140704）与 #128944 所记录的缺陷，在 2026 年 11 月发布的 rustc 1.100.1 上依然完整复现。该构建故障呈现两级失败链：第一级，rustc 在 windows-gnu 目标上实现 raw-dylib 时会生成临时 .def 文件并调用外部 dlltool 合成导入库，虽然 rust-mingw 组件在 lib\rustlib\x86_64-pc-windows-gnu\bin\self-contained\ 中自带了 dlltool.exe，但该目录不在默认搜索路径，导致直接报错 error: Error calling dlltool 'dlltool.exe': program not found；第二级，即便将该 self-contained 目录加入 PATH 或经 -C dlltool=... 指定内置 dlltool.exe，GNU dlltool.exe 内部仍须派生汇编器 as.exe 与链接器 ld.exe 生成导入桩，而 rustup 的 self-contained 目录只分发了 ld.exe、未分发 as.exe，编译随即终止于 error: dlltool could not create import library ...: CreateProcess。需要特别警惕的是，此阻塞会波及所有依赖 windows-link 的传递 crate（包括 windows-sys >= 0.61、chrono >= 0.4.40、getrandom >= 0.3 及依赖它们的 tokio/mio/socket2/parking_lot 生态）。

在保持“零 MSVC”约束的前提下，有三条可落地的工程绕过路径。首选方案是对 winsqlite3.dll 放弃 raw-dylib，改用 LoadLibraryW/LoadLibraryExW（显式定位 %SystemRoot%\System32\winsqlite3.dll 以规避工作目录或 PATH 中第三方 DLL 的加载顺序冲突）配合 GetProcAddress 并将函数指针缓存于 OnceLock，此法彻底绕开 dlltool 且支持高版本导出按需探测。第二条路径是若工程本身（或 windows-sys >= 0.61 等依赖）必须使用 raw-dylib，则引入不依赖外部 as.exe 的独立 llvm-dlltool.exe 并传 -C dlltool=<path>\llvm-dlltool.exe，或用 .bat 脚本封装 zig dlltool %* 后传 -C dlltool=dlltool.bat（注意 rustc 将 -C dlltool 值视为单一可执行路径，直接传含空格的 "zig dlltool" 会报错 program not found）。第三条路径则是打包便携版 MinGW-w64（如 WinLibs）或 MSYS2 ucrt64 binutils 加入 PATH 以补齐 as.exe。

2.2 x64 调用约定、内置线程模式、WAL 支持与符号避坑清单

在调用约定方面，微软版 winsqlite3.h 将常规导出 API（SQLITE_APICALL）与回调函数（SQLITE_CALLBACK）定义为 __stdcall，而可变参接口（SQLITE_CDECL）维持 __cdecl。然而在 Windows x86_64 架构下全平台仅存在单一标准调用约定，__stdcall 与 __cdecl 不存在任何寄存器分配、栈平衡或 @N 符号装饰差异。因此，在 x86_64-pc-windows-gnu 目标上，Rust 的 extern "C" 与 extern "system" 在二进制 ABI 层面完全等价；出于头文件契约一致性和代码可读性，仍推荐将所有定参函数与回调标为 extern "system"，仅对可变参接口使用 extern "C"（注：libsqlite3-sys 拒绝支持 32 位 winsqlite3 源于 32 位 SysWOW64\winsqlite3.dll 的非典型 __stdcall 导出，纯 x64 进程不受影响）。

在版本基线与默认线程模式方面，Windows 11 24H2（Build 26100）初始分发版本为 3.43.2.0（2023-10-10），自 2026 年 1 月 13 日累积更新（如修复 CVE-2025-6965 的 Windows 11 KB5073455 与 Server 2025 KB5073379）起，系统内置 winsqlite3.dll 已升级至 3.51.1.0（源码时间 2025-11-28，已在 Build 26100.8117 上实测验证；且受 Windows 资源保护 WRP 管控，严禁手动替换）。社区对 C:\Windows\System32\winsqlite3.dll（v3.43.2）的 PRAGMA compile_options 转储（共 51 项）、逆向维基记录及上游 SQLite Makefile.msc 的 FOR_WIN10 编译配置均显示，微软版内置 THREADSAFE=1（默认 Serialized 串行化线程模式，运行时 sqlite3_threadsafe() 返回 1）。Sidecar 启动时可通过 sqlite3_threadsafe() 与 PRAGMA compile_options 二次自检，在单连接级经 sqlite3_open_v2 显式传入 SQLITE_OPEN_NOMUTEX（Multi-thread，由 Rust Mutex 独占连接免除 SQLite 内部锁）或 SQLITE_OPEN_FULLMUTEX（Serialized），而不应调用全局 sqlite3_config 更改进程级线程模式。

在 WAL 模式与 synchronous=NORMAL 支持方面，winsqlite3.dll 自 Windows 10 Build 10.0.10586 起即完整导出 sqlite3_wal_autocheckpoint、sqlite3_wal_checkpoint、sqlite3_wal_checkpoint_v2 与 sqlite3_wal_hook，完整支持 PRAGMA journal_mode = WAL;、PRAGMA synchronous = NORMAL; 及 PRAGMA busy_timeout。工程落地上有两处关键边界需权衡：其一，WAL + synchronous=NORMAL 跳过每次提交的磁盘同步（仅在 checkpoint 落盘），虽可确保进程崩溃或断电后数据库不损坏，但在操作系统崩溃或突然断电时可能回滚最近已提交的事务，若治理状态机要求严苛断电持久性则应评估 synchronous=FULL 或关键节点显式 checkpoint；其二，2026 年 1 月补丁升级后的 3.51.1.0 已纳入上游 3.50.0 对 winOpen/winAccess 的 NORETRY 修复（消除受限权限探测导致的数秒阻塞），但上游 SQLite 在 3.51.3（2026-03-13）方修复了一项 WAL-reset 损坏缺陷，故未跟进更新补丁的 3.51.1.0 环境应在启动日志记录 sqlite3_libversion() / sqlite3_sourceid() 以便运维追踪。

关于已启用选项与须避开的符号，社区对系统 winsqlite3.dll 的编译选项转储显示其启用了 THREADSAFE=1、ENABLE_FTS5、ENABLE_RTREE、ENABLE_GEOPOLY、ENABLE_RBU、ENABLE_COLUMN_METADATA、ENABLE_DBPAGE_VTAB，并导出了 sqlite3_serialize/deserialize 与 sqlite3_snapshot_*。但需注意，微软官方 Win32 扩展 API 文档仅明确列出至 Build 10.0.22000（sqlite3_hard_heap_limit64）的导出增补，并未公开 Build 26100/26300 上 3.51.1.0 的完整导出表。下表归纳 Sidecar 必须避开或动态探测的符号族：

符号 / 特性类别

具体 C API 符号示例

现状与风险

Sidecar 处理规范

编译期裁剪族（明确缺失）

sqlite3_unlock_notify、sqlite3_preupdate_hook/old/new、sqlite3session_*/sqlite3changeset_*、sqlite3_stmt_scanstatus*、sqlite3_key/rekey

未出现在 winsqlite3.dll 导出表及微软 Win32 扩展 API 列表；内置亦无 REGEXP SQL 函数（执行报 no such function: REGEXP）

严禁声明与调用；并发写冲突改用 PRAGMA busy_timeout + 应用层单写者队列

高版本漂移符号（3.34–3.52+ 新增）

sqlite3_txn_state（3.34）、sqlite3_changes64（3.37）、sqlite3_error_offset（3.38）、sqlite3_normalized_sql、sqlite3_db_status64/sqlite3_set_errmsg（3.51）、sqlite3_str_truncate/sqlite3_carray_bind_v2（3.51 之后）

未打 2026-01 补丁的 Win11 26100 仍为 3.43.2.0，3.51 之后新增符号在 3.51.1.0 中亦缺失；且系统 DLL 导出常滞后于上游版本

禁止静态 IAT 绑定；核心调用收敛至 Build 10586–18362 稳定子集（open_v2、prepare_v2/v3、step、bind_*、column_*、wal_checkpoint_v2），超出基线者仅通过 GetProcAddress 可选探测

动态扩展加载

sqlite3_load_extension、sqlite3_enable_load_extension

桌面 winsqlite3.dll 虽自 Build 10586 起导出，但默认在运行时处于安全禁用状态

治理 Sidecar 保持禁用，不启用外部扩展加载

C 可变参 API

sqlite3_config、sqlite3_db_config、sqlite3_mprintf、sqlite3_str_appendf

历史上上游/头文件生成曾出现对变参 sqlite3_str_appendf 误标 SQLITE_APICALL 的缺陷

在 Rust FFI 中一律避开变参接口，连接与性能参数通过 PRAGMA 配置

3. NtQueryInformationProcess 信息类 92（ProcessSequenceNumber）不变量

ProcessSequenceNumber 是自 Windows 10 RS4（1803）起引入的只读进程信息类（底层 EPROCESS.SequenceNumber 扩展字段始于 1607，内核导出 PsGetProcessSequenceNumber 始于 1703），返回系统本次启动周期内单调递增、绝不复用的 64 位进程序列号；ETW 与遥测使用的 ProcessStartKey 即按 ProcessSequenceNumber | (BootId << 48) 构造，是消除 PID 复用误杀的核心标识。

校验维度

Windows 11 x64（26100/26300）精确规格

内核与 FFI 验证细则

信息类编号与操作方向

ProcessSequenceNumber = 92（0x5C），仅支持 Query

Set 操作不可用（N/A）；需在原生 64 位进程中调用（社区实测 32 位 WOW64 调用受限）

输出缓冲区类型与精确大小

Rust u64（C ULONGLONG / ULONG64），精确 8 字节

传入 ProcessInformationLength != 8 返回 STATUS_INFO_LENGTH_MISMATCH（0xC0000004）；成功返回 STATUS_SUCCESS（0x00000000）且 *ReturnLength == 8

最低进程访问权限

PROCESS_QUERY_LIMITED_INFORMATION（0x1000）

PROCESS_QUERY_INFORMATION（0x0400）亦满足要求；相比同样含序列号的信息类 64（ProcessTelemetryIdInformation，社区在 psutil#2702 中指出其跨非管理员用户查询预期受限），类 92 载荷最小且权限要求明确

对已终止进程（仍持打开句柄）的查询行为

架构高度预期返回 STATUS_SUCCESS（0x00000000）与原 u64 序列号，但无 Build 26100+ 公开文档直接证实

详见下方内核路径分析与防御性工程契约

关于“通过仍处于打开状态的句柄查询已终止进程时，究竟返回原序列号还是返回 STATUS_PROCESS_IS_TERMINATING（0xC000010A）”，必须明确划清公开证据与内核机制推断的边界。微软从未公开文档化信息类 92，社区权威逆向索引 NtDoc（m417z/ntdoc）虽记录了输出类型 ULONGLONG 与最低权限 PROCESS_QUERY_LIMITED_INFORMATION，但并未记载该类对已终止进程句柄的返回码，公开资料中亦缺乏 Windows 11 Build 26100/26300 上 nt!NtQueryInformationProcess case 0x5C 分支的直接反汇编证实。

从 NT 内核 NtQueryInformationProcess 的通用实现架构来看，只要调用方仍持有打开的进程句柄，EPROCESS 对象就不会被对象管理器销毁，ObReferenceObjectByHandle 仍可成功获取对象指针。内核仅在目标信息类需要访问进程退出阶段已拆解的易失资源（如地址空间、PEB、镜像节对象或句柄表）时，才会调用 ExAcquireRundownProtection(&Process->RundownProtect) 并在进程已终止时返回 STATUS_PROCESS_IS_TERMINATING（0xC000010A）——例如一致性测试明确验证 ProcessImageInformation 在进程终止后返回 0xC000010A。相反，直接读取 EPROCESS 内联字段的信息类（如 ProcessBasicInformation 读取 ExitStatus/UniqueProcessId 与 ProcessTimes 读取 CreateTime/ExitTime）不获取 RundownProtect，对已退出句柄继续返回 STATUS_SUCCESS。由于 EPROCESS.SequenceNumber 是在进程创建时写入且终身不变的 8 字节内联标量（Uint8B，内核导出函数 PsGetProcessSequenceNumber(PEPROCESS) 直接读取该值），其在内核实现上无需获取 RundownProtect，架构层面高度预期在进程终止后依然返回 STATUS_SUCCESS（0x00000000）与原始 u64 序列号。

由于信息类 92 属未文档化 NT 内部接口且缺少 Build 26100/26300 的直接官方背书，Rust 作业治理 Sidecar 应建立三层防御不变量：第一，在 CreateProcessW 返回句柄后（进程存活期，或 CREATE_SUSPENDED 恢复前）第一时间调用 NtQueryInformationProcess(hProc, 92, &mut seq, 8, &mut ret_len) 并将 (pid, seq, create_time) 立即持久化至 SQLite，绝不依赖进程退出后再补采；第二，所有事后复核分支显式兼容 STATUS_PROCESS_IS_TERMINATING（0xC000010A），触发时回退至已持久化的 seq 与确保支持退出态查询的 ProcessTimes（信息类 4）；第三，在目标 Windows 11 Build 26100/26300 的 Sidecar CI 套件中固化一条回归单测（派生短命进程 → WaitForSingleObject 确认退出 → 保持仅含 0x1000 权限的句柄打开并查询类 92），以实际运行结果锁定部署基线行为。

引用的文献

1. Does ActiveProcessLimit=0 synchronize in-flight Windows Job, https://learn.microsoft.com/en-us/answers/a/13061890 2. TKCode/docs/terminal/research/02-pty.md at main - GitHub, https://github.com/AtomUICommunity/TKCode/blob/main/docs/terminal/research/02-pty.md 3. Processes | Abdelrahman Elogeel's Blog - WordPress.com, https://elogeel.wordpress.com/2010/11/03/processes/ 4. ReleasePseudoConsole function - Windows Console - Microsoft Learn, https://learn.microsoft.com/en-us/windows/console/releasepseudoconsole 5. ClosePseudoConsole function - Windows Console - Microsoft Learn, https://learn.microsoft.com/en-us/windows/console/closepseudoconsole 6. Is there a working SQLite.dll ?-VBForums, https://www.vbforums.com/showthread.php?911454-Is-there-a-working-SQLite-dll 7. Windows Native API Essentials | PDF - Scribd, https://www.scribd.com/document/847859481/Windows-Native-API-Programming 8. Failure to compile unit tests for procedural macros on stable-x86_64, https://github.com/rust-lang/rust/issues/128944 9. Rust on Windows without Visual Studio: what builds with the GNU, https://dev.to/fxdgif/rust-on-windows-without-visual-studio-what-builds-with-the-gnu-toolchain-and-what-doesnt-39bo 10. Windows平台SQLite连接稳定性诊断与修复实践 - CSDN, https://www.csdn.net/detail/weixin_33402252/156258 11. GetProcessStartKey.ps1 - GitHub Gist, https://gist.github.com/mattifestation/3c2e8f80ca1fe1a7e276ee2607da8d18 12. ntoskrnl/ps/query.c Source File - ReactOS, https://doxygen.reactos.org/d8/d22/ntoskrnl_2ps_2query_8c_source.html 13. 奇安信攻防社区-Peb小结, https://mdrforum.butian.net/share/1526 14. Making NtCreateUserProcess Work - Capt. Meelo, https://captmeelo.com/redteam/maldev/2022/05/10/ntcreateuserprocess.html 15. 03-03 Windows 软件体系- 进程创建完整流程从CreateProcess到内核, https://blog.csdn.net/lza_csdn2019/article/details/170864570 16. PROC_THREAD_ATTRIBUTE_L, http://www.rohitab.com/discuss/topic/38601-proc-thread-attribute-list-structure-documentation/ 17. VXUG-Papers/BlockDlls.b.cpp at main - GitHub, https://g... (line truncated to 2000 chars)

# 故障台账（dsh-win-jobd）

> 分支：`fix/high-risk-stop-settlement` @ `1487681`（未合并；编写时 `main` 为 `8651a5e`，当前 `main` 为 docs-only 的 `bd3015e`）。
> 规则：只记录可复现的故障或明确的验证缺口；没有真机证据的项标 `UNVERIFIED`。

| ID | 类型 | 现象 | 复现 | 根因 | 修复 | 回归 | 真机状态 |
|---|---|---|---|---|---|---|---|
| J-001 | 编译失败（测试目标） | `cargo test --workspace --offline` 在 `win-broker` 测试目标编译失败：`expected i64, found isize` | `cargo test --workspace --offline` | `crates/win-broker/src/broker.rs:1121` 与 `src/audit.rs:301` 把 `Handle::raw()`（`isize`）直接赋给 `[i64; 3]` 的 `stdio` | 待修：测试代码显式转换并重新编译 | `cargo test --workspace` | FAIL（Windows 11，Rust 1.100.1） |
| J-002 | 测试覆盖缺口 | `packages/dsh-win-jobd` 的 JS 测试为 `fail 0 / skipped 110` | `cd packages/dsh-win-jobd && npm test` | 缺少可解析的 `@deepseek-ai/dsh` 宿主，L7 后改为显式 skip | 未修；需要宿主环境实跑 | `npm test` | UNVERIFIED |
| J-003 | 真机验证缺口 | Windows 门禁 `tools/run-gates.mjs` 未执行 | 构建产物后运行 `node tools/run-gates.mjs --exe ...` | 当前只做到测试目标编译；Rust 测试尚未跑通 | 待补跑 | `tools/run-gates.mjs` | UNVERIFIED |
| J-004 | 合并阻塞 | 分支尚未并入 `main` | `git merge --no-ff origin/fix/high-risk-stop-settlement` 后跑测试 | J-001 失败，按“测试通过才合并”暂停 | 修 J-001 并通过后再评估 | `cargo test` / gates | BLOCKED |

## 修复前后必须重跑

- `cargo test --workspace --offline`（先修 J-001）
- `cd packages/dsh-win-jobd && npm test`（J-002）
- `node tools/run-gates.mjs --exe <release exe>`（J-003）

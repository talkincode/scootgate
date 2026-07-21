# ScootGate Agent 说明

ScootGate 是独立 AI Provider API 网关。它消费授权快照、强制经 上游代理
出站、转发受限 Provider API，并通过 MQTT 上报用量和接收授权刷新通知。

## 修改边界

- 保持 fail-closed：授权、上游代理出口或 Provider TLS 校验失败时不得回落直连。
- 不在本项目实现用户、租户、套餐或 API-key 管理控制面。
- 不自动重试 Provider 请求，避免重复计费。
- 不把原始客户端 API key 写入缓存、日志或 MQTT 事件。
- 新增一级能力必须补充 `tests/` 下的进程级集成测试并更新 README。

## 验收矩阵（硬性规定）

完整矩阵唯一维护在 [`docs/roadmap.md`](./docs/roadmap.md) 的
"验收矩阵"章节，本节只写规则，不复制内容。以下为 MUST 级底线：

1. 每个一级功能至少有一条 Happy Path E2E（本仓库为进程级集成测试）。
2. 每个高风险功能（资金/计费副作用、权限、数据破坏、外部副作用）
   至少覆盖一条失败路径。
3. 每个涉及权限的功能至少验证两种角色（有权 key 与无权/吊销 key）。
4. 每个会修改系统状态的操作至少验证一次失败后的恢复或回滚。
5. 新增一级业务功能时，必须同步新增对应 E2E 并更新
   `docs/roadmap.md` 的验收矩阵，否则变更不完整。

## 目标与边界事实来源

- 项目画像、非目标铁律与方向：[`docs/roadmap.md`](./docs/roadmap.md)。
- 分布式路由能力设计基线：
  [`docs/model-routing-load-balancing-draft.md`](./docs/model-routing-load-balancing-draft.md)。
- 新需求先对照 roadmap 的"非目标（铁律）"；越界需求必须先经用户确认。

## 验证

提交前至少执行：

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo audit
cargo test --locked
cargo llvm-cov --locked --all-targets --summary-only --fail-under-lines 80
cargo build --release --locked
git diff --check
```

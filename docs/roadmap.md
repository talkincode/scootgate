# ScootGate 项目画像与方向

- 状态：Living Document
- 更新：2026-07-23
- 定位：北极星与护栏。本文回答"做成什么样、绝不做什么、验证到什么程度"，
  不规定实现顺序与施工步骤。分布式路由能力的设计基线见
  [模型路由与负载均衡开发草案](./model-routing-load-balancing-draft.md)。

## 项目概述

ScootGate 是独立部署、默认拒绝（fail-closed）的 AI Provider API 网关。
它面向持有受控 API key 的客户端，消费控制面下发的版本化授权快照完成鉴权，
把 OpenAI / Anthropic 兼容请求经强制 forward proxy 转发到真实 Provider，
并通过 MQTT 上报非权威用量事件、接收授权刷新通知。

```text
                ┌─────────────────────────────┐
                │ 控制面（外部系统）          │
                │ 授权快照 HTTPS ／ MQTT 通知 │
                └──────────┬──────────────────┘
                           │ 拉取 + 通知
客户端 ─HTTP(S)─► ScootGate ┴────► forward proxy ──强制 TLS──► 后端 Provider
  (API key)     │ 鉴权 · 模型路由 · 加权负载 · 熔断  (CONNECT/SOCKS5，不可绕过)
                │ 有界读取 · 凭据注入 · 入口 TLS 可选
                ├─ health listener（/healthz /readyz，独立端口）
                └─ MQTT ◄── 幂等用量事件（schema 2，非权威）
```

## 项目画像（目标状态）

做好之后，ScootGate 是一个**可以放心暴露给不受信客户端的窄门**：

- 任何一条鉴权、出口或 TLS 链路失效时，请求失败而不是降级——宁可拒绝服务，
  也不泄露流量或凭据。安全性 > 可用性 > 性能，这个排序不因故障场景改变。
- 客户端永远只看到稳定的公共 API 面：稳定的模型名、稳定的错误语义，
  看不到后端 origin、真实模型名、凭据引用或内部失败堆栈。
- 多个节点可用统一域名对外服务，每个节点独立完整（无共享热状态），
  单节点故障只损失容量，不损失正确性。
- 一次客户端请求至多产生一次 Provider 计费副作用；任何"可能已发出"的请求
  绝不自动重试。计费正确性 > 请求成功率。
- 每条请求的路由决策、发送状态与失败阶段可以从结构化日志和用量事件中还原，
  但任何观测通道不携带凭据与提示词正文。
- 配置与路由数据版本化、校验后原子生效；坏配置被整体拒绝，
  进行中的请求不被热更新破坏。

## 当前能力清单

以下能力均有进程级集成测试支撑（`tests/scootgate_integration.rs`）：

- **双 listener 启动与健康面**：API 与 health 独立端口，`/healthz`、`/readyz`；
  证据：`gate_starts_from_its_own_config_with_separate_api_and_health_listeners`。
- **授权快照鉴权（fail-closed）**：无快照时不就绪且拒绝所有 key，
  只缓存 SHA-256 摘要，新版本快照吊销旧 key；证据：
  `gate_rejects_api_keys_and_stays_unready_until_a_snapshot_loads`、
  `gate_authorizes_keys_from_control_plane_snapshot_and_caches_digests_only`、
  `gate_revokes_keys_when_the_control_plane_publishes_a_newer_snapshot`。
- **强制 forward proxy 出站**：所有 Provider 流量经 HTTP CONNECT/SOCKS5，
  代理不可用映射为 502，无直连回落；证据：
  `gate_maps_unreachable_egress_to_bad_gateway_without_direct_fallback`
  及各转发测试中的 CONNECT 断言。
- **OpenAI 兼容转发**（`POST /v1/chat/completions`，含 Ollama 兼容面）：
  请求体原样透传、上游凭据注入、客户端 key 不出网；证据：
  `gate_relays_openai_chat_completions_through_the_egress_proxy`、
  `gate_relays_ollama_openai_compatible_chat_completion_verbatim`。
- **Responses-to-Chat 显式适配器**（默认关闭）：把受支持的
  `POST /v1/responses` 文本、函数工具、函数调用历史和 chunked SSE 转换到
  上游 Chat Completions；不可转换字段在出网前拒绝，客户端取消传播，仍遵守
  强制代理与 PossiblySent 禁止重试；证据：
  `gate_converts_responses_requests_to_chat_completions_and_back`、
  `gate_converts_chunked_chat_sse_into_responses_events_incrementally`、
  `gate_converts_streaming_chat_tool_calls_into_responses_function_events`。
- **Anthropic 转发与 SSE**（`POST /v1/messages`）：增量流式转发、
  客户端取消传播；证据：
  `gate_streams_anthropic_sse_incrementally_and_propagates_client_cancel`、
  `gate_streams_ollama_openai_compatible_sse_to_completion`。
- **可靠用量事件上报**：非权威 schema 2 事件先原子写入有界磁盘 outbox，
  MQTT QoS 1 PUBACK 后删除；断线／重启按稳定 `event_id` 重放，满盘
  `drop_newest` 并计数但数据面继续服务。事件含路由、发送态、计费态、
  首包时延以及 Provider 原生 token usage（缺失为 `null`，不估算），
  不含凭据、请求或响应正文；证据：
  `gate_publishes_idempotent_usage_events_for_relayed_requests`、
  `gate_replays_persisted_usage_after_restart_and_puback_removes_it`、
  `gate_drops_new_usage_when_the_outbox_is_full_but_keeps_serving`。
- **授权刷新通知**：MQTT 通知触发受认证的完整重拉；证据：
  `gate_repolls_the_control_plane_when_mqtt_announces_a_newer_snapshot`。
- **有界防护**：慢请求头超时、在途并发上限；证据：
  `gate_bounds_slow_request_heads_and_in_flight_requests`。
- **fail-fast 启动与有界停机**：listener 绑定失败即退出、SIGTERM 干净退出；
  证据：`gate_fails_startup_if_either_listener_cannot_bind`、
  `gate_exits_cleanly_on_sigterm`。
- **Provider/代理 TLS 强制校验**：rustls + webpki-roots，
  额外私有 CA 经 `SCOOTGATE_EXTRA_CA_CERTS` 注入（`src/tls.rs`）；
  不存在跳过校验的配置。
- **公共模型目录与模型路由**：客户端只见 `[models]` 公共名，
  网关按协议面路由并把 `model` 改写为后端真实名；`GET /v1/models`
  只列公共目录；未知模型 404、能力不支持 400，均不出网；证据：
  `gate_serves_the_public_model_catalog_to_authorized_keys_only`、
  `gate_rejects_unknown_models_and_unsupported_capabilities_without_dialing`。
- **多后端加权负载**：加权 P2C（默认）与 weighted_random（降级），
  节点本地在途上限与 EWMA 首字节反馈，无共享热状态；证据：
  `gate_spreads_weighted_random_traffic_across_both_backends`。
- **故障隔离（熔断／安全改选／凭据停用／限流冷却）**：仅在
  DefinitelyNotSent 时至多改选一次；PossiblySent 绝不重试；连续传输失败
  熔断、冷却后单飞探活恢复；上游 401/403 停用 backend 并对客户端 502；
  429 原样转发并冷却该 backend；证据：
  `gate_reselects_once_when_the_first_backend_definitely_never_received_bytes`、
  `gate_never_retries_after_bytes_may_have_reached_a_provider`、
  `gate_opens_the_circuit_after_repeated_failures_and_recovers_after_cooldown`、
  `gate_disables_a_backend_whose_credential_is_rejected_upstream`、
  `gate_relays_provider_429_and_cools_the_backend_down`。
- **原生入口 TLS（可选）**：配置 `[server.tls]` 后 API listener 以 rustls
  终止 TLS（最低 1.2），明文请求不被服务；未配置为开发明文模式；证据：
  `gate_terminates_native_tls_at_the_api_listener`。
- **凭据分离与 fail-fast 解析**：`[credentials]` 只引用 env 或文件，
  启动时缺失即拒绝启动；配置文件与日志中无凭据明文（`src/gate/routing/`）。
- **snapshot 路由快照模式**：`[routing_source] mode = "snapshot"` 时路由
  数据（backends/models）由控制面版本化下发，校验后原子替换、版本严格
  单调、坏快照整体拒绝并保留旧表；本地缓存供重启热加载；MQTT
  `{prefix}/routing/notify` 触发重拉；控制面失联超过 `max_stale_secs`
  转 unready 但继续服务旧表；static/snapshot 严格互斥；证据：
  `gate_boots_from_a_routing_snapshot_and_hot_swaps_to_newer_versions`、
  `gate_keeps_the_last_good_snapshot_when_the_control_plane_serves_garbage`。

尚不存在的能力（勿当现状）：dns-controller、`/metrics` 端点——
均属"方向与意图"。

## 非目标（铁律）

- 不实现用户、租户、套餐或 API key 生命周期管理控制面；只消费快照。
- 不提供任何绕过鉴权、绕过 forward proxy 或跳过 TLS 校验的配置开关。
- 不自动重试可能已到达 Provider 的请求；不做对冲请求与多后端竞速。
- 不把客户端原始 API key 或 Provider 凭据写入缓存、日志、错误响应或事件。
- 不把用量事件当作权威计费账本（权威计费需另立设计）。
- 不做任意规则 DSL、正则或脚本化路由；不做任意或隐式跨协议转换。
  仅允许配置显式开启、公开契约列出且不可转换字段 fail-closed 的适配器。
- 不在请求热路径引入中心数据库、分布式锁或节点共识。
- 不自动发现互联网上的后端。

## 方向与意图

以下方向的完整设计基线与冻结决策见
[开发草案](./model-routing-load-balancing-draft.md)；本节只声明去向，
不复述施工细节。

- **统一域名的分布式入口**：节点自终止入口 TLS（已达成），DNS 完成节点
  发现与摘除（dns-controller 待做），不依赖外部 L7 反向代理。
  服务于"单节点故障只损失容量"的画像。
- **公共模型目录**：已达成——客户端用稳定逻辑模型名，网关改写为后端
  真实模型名，`/v1/models` 只暴露公共目录。服务于"稳定公共 API 面"。
- **多后端负载与容量保护**：已达成——节点本地的加权选择、在途上限与
  故障隔离，不引入共享热状态。服务于"无共享热状态"与计费正确性边界。
- **版本化路由快照**：已达成——路由数据与凭据分离（static 模式），
  snapshot 模式下控制面下发、校验后原子替换、static/snapshot 互斥。
  服务于"坏配置整体拒绝"。
- **用量事件 schema v2 与磁盘 outbox**：已达成——有界持久化、QoS 1
  确认后删除、重启重放、满盘丢新并告警，以及 Provider 原生 token usage
  提取；仍严格是非权威观测通道。
- **待定**：`/metrics` 端点（草案 §18.3）。
- **已决**：Anthropic Messages 前端入口保留为独立协议面
  `anthropic_messages`（草案 §23 冻结项已落地）。
- **已决**：Responses-to-Chat 作为默认关闭的显式适配器，不新增 backend
  protocol，也不把它扩展为通用转换 DSL。

## 完成的样子

> 当以下可观察结果同时成立时，对应能力才算真正达成。

- 仓库质量门禁全绿：fmt / clippy `-D warnings` / audit / test /
  覆盖率 ≥ 80% / release 构建 / `git diff --check`。
- 验收矩阵中"当前能力"各行无 `❌ 缺口`；新增一级功能当日即有对应行。
- 分布式路由方向达成时，草案 §22 的 14 条验收标准全部转化为
  可重复执行的进程级测试或检查命令并通过。
- 观测通道抽查（日志、事件、错误响应）找不到任何凭据或提示词正文。
- README、示例配置与实现一致；文档描述的每个配置键都能被解析测试接受。

## 验收矩阵（业务能力覆盖矩阵）

> 覆盖底线（硬性规定，MUST）：
>
> 1. 每个一级功能至少有一条 Happy Path E2E（本仓库为进程级集成测试）。
> 2. 每个高风险功能至少覆盖一条失败路径。
> 3. 每个涉及权限的功能至少验证两种角色（有权 key ／ 无权或吊销 key）。
> 4. 每个会修改系统状态的操作至少验证一次失败后的恢复或回滚。
> 5. 每次新增一级业务功能，必须同步新增对应 E2E 并登记进本矩阵。

证据均位于 `tests/scootgate_integration.rs`，以用例函数名标识。

### 当前能力

| 一级功能 | 风险级别 | Happy Path E2E | 失败路径 | 权限角色覆盖 | 失败恢复/回滚 | 证据（用例） |
| --- | --- | --- | --- | --- | --- | --- |
| 授权快照鉴权 | 高（权限） | ✅ | ✅ 无快照拒绝 | ✅ 有效 key／未授权 key／吊销 key | ✅ 新快照原子替换旧快照 | `gate_authorizes_keys_from_control_plane_snapshot_and_caches_digests_only`、`gate_rejects_api_keys_and_stays_unready_until_a_snapshot_loads`、`gate_revokes_keys_when_the_control_plane_publishes_a_newer_snapshot` |
| OpenAI 兼容转发 | 高（计费副作用） | ✅ | ✅ 出口不可达→502 | ✅ 同鉴权行 | 不适用（无状态变更；禁止重试是铁律） | `gate_relays_openai_chat_completions_through_the_egress_proxy`、`gate_relays_ollama_openai_compatible_chat_completion_verbatim` |
| Responses-to-Chat 显式适配器 | 高（权限／计费副作用） | ✅ 非流式／chunked SSE／函数工具／refusal | ✅ 不可转换或类型错误字段出网前 400；首个畸形 SSE→502；截断流不伪造完成；取消传播；代理断路 502 | ✅ 有效 key／缺失 key／吊销 key | ✅ 代理恢复后重新 200 | `gate_converts_responses_requests_to_chat_completions_and_back`、`gate_preserves_non_streaming_chat_refusals`、`gate_converts_chunked_chat_sse_into_responses_events_incrementally`、`gate_converts_responses_function_tools_and_chat_tool_calls`、`gate_rejects_unconvertible_responses_fields_before_egress`、`gate_rejects_invalid_responses_state_fields_before_egress`、`gate_rejects_invalid_responses_option_types_before_egress`、`gate_returns_bad_gateway_before_committing_an_invalid_responses_stream`、`gate_never_completes_a_truncated_responses_stream`、`gate_authorizes_responses_requests_before_running_the_adapter`、`gate_fails_closed_and_recovers_responses_requests_with_the_egress_proxy` |
| Anthropic 转发与 SSE | 高（计费副作用） | ✅ | ✅ 客户端取消传播 | ✅ 同鉴权行 | 不适用（同上） | `gate_streams_anthropic_sse_incrementally_and_propagates_client_cancel`、`gate_streams_ollama_openai_compatible_sse_to_completion` |
| 强制 forward proxy 出站 | 高 | ✅ 转发测试断言 CONNECT | ✅ 不可达→502 无直连 | 不适用（服务身份来自环境） | 不适用（无状态变更） | `gate_maps_unreachable_egress_to_bad_gateway_without_direct_fallback` |
| 可靠用量事件上报 | 中（外部副作用） | ✅ 原子落盘→QoS 1 投递，含 Provider 原生 token | ✅ broker 不可用仍服务；满盘丢新并计数 | 不适用（观测通道；数据面权限同鉴权行） | ✅ 重启重放保留 event_id，PUBACK 后删除 | `gate_publishes_idempotent_usage_events_for_relayed_requests`、`gate_replays_persisted_usage_after_restart_and_puback_removes_it`、`gate_drops_new_usage_when_the_outbox_is_full_but_keeps_serving` |
| 授权刷新通知 | 中 | ✅ 通知触发重拉 | ⚠️ 旧/重放版本拒绝有单元测试（`src/gate/auth.rs`），缺进程级 E2E | 不适用（通知只触发受认证拉取） | ✅ 拉取失败保留旧快照（fail-closed 设计） | `gate_repolls_the_control_plane_when_mqtt_announces_a_newer_snapshot` |
| 健康与就绪面 | 低 | ✅ | ✅ 无快照时不就绪 | 不适用（设计上无鉴权，靠网络隔离） | 不适用（只读） | `gate_starts_from_its_own_config_with_separate_api_and_health_listeners` |
| 有界防护 | 中 | ✅ 正常请求不受限 | ✅ 慢头超时、并发上限 | 不适用 | 不适用（保护本身即失败路径） | `gate_bounds_slow_request_heads_and_in_flight_requests` |
| 启动与停机生命周期 | 中 | ✅ SIGTERM 干净退出 | ✅ 绑定失败即退出 | 不适用 | 待核验：排空超时的强制退出无显式用例 | `gate_exits_cleanly_on_sigterm`、`gate_fails_startup_if_either_listener_cannot_bind` |
| 公共模型目录与改写（`/v1/models`） | 中 | ✅ 目录列举＋改写转发 | ✅ 未知模型 404／能力不支持 400，均不出网 | ✅ 有效 key 200／吊销 key 401 | 不适用（只读目录） | `gate_serves_the_public_model_catalog_to_authorized_keys_only`、`gate_rejects_unknown_models_and_unsupported_capabilities_without_dialing` |
| 多后端加权负载 | 高 | ✅ 等权流量落双后端 | ✅ 独占后端故障时改选 | ✅ 同鉴权行 | ✅ 后端恢复后重新收流（熔断行） | `gate_spreads_weighted_random_traffic_across_both_backends` |
| 故障隔离（熔断／安全改选） | 高（计费副作用） | ✅ DefinitelyNotSent 改选成功 | ✅ PossiblySent 绝不重试→502；连续失败熔断→503 | ✅ 同鉴权行 | ✅ 冷却后单飞探活恢复 200 | `gate_reselects_once_when_the_first_backend_definitely_never_received_bytes`、`gate_never_retries_after_bytes_may_have_reached_a_provider`、`gate_opens_the_circuit_after_repeated_failures_and_recovers_after_cooldown` |
| 上游凭据保护（401/403 停用、429 冷却） | 高（权限／计费） | ✅ 429 原样转发并转移流量 | ✅ 上游 401→客户端 502 且不重放凭据 | ✅ 同鉴权行 | ✅ 停用后 503 甩负载（fail-closed） | `gate_disables_a_backend_whose_credential_is_rejected_upstream`、`gate_relays_provider_429_and_cools_the_backend_down` |
| 原生入口 TLS | 高 | ✅ TLS 客户端被服务 | ✅ 明文请求不被服务 | ✅ 同鉴权行（TLS 内仍需 key） | 不适用（无状态变更） | `gate_terminates_native_tls_at_the_api_listener` |
| 版本化路由快照（snapshot 模式） | 高 | ✅ 无缓存冷启动→就绪→热切换新版本 | ✅ 非法快照（未知凭据引用）整体拒绝，服务不中断 | ✅ 同鉴权行（数据面仍需 key）；控制面拉取持 bearer token | ✅ 坏版本保留旧表，后续有效版本恢复 | `gate_boots_from_a_routing_snapshot_and_hot_swaps_to_newer_versions`、`gate_keeps_the_last_good_snapshot_when_the_control_plane_serves_garbage` |

缺口最低期望：

- 授权通知失败路径：进程级验证旧版本/非法快照通知不导致状态回退
  （单元层已覆盖版本单调性）。
- 停机排空：验证超过 `grace_period` 后进程仍有界退出。

### 规划能力（未实现，合入时按第 5 条底线登记）

| 一级功能 | 风险级别 | 状态 | 验收面来源 |
| --- | --- | --- | --- |
| dns-controller 节点发现与摘除 | 高 | ❌ 缺口（待实现） | 草案 §18.4 |
| `/metrics` 端点 | 低 | ❌ 缺口（待定） | 草案 §18.3 |

## 维护规则

- 实现与本文冲突时，以代码与可运行测试为事实来源，冲突处标注"需修订"。
- 新需求先对照"非目标"；越界需求必须先经用户确认修改铁律。
- 新增/下线一级功能时同步增删矩阵行；日常任务进度不进入本文档。

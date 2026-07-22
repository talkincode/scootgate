# ScootGate 分布式模型路由与后端负载均衡开发草案

- 状态：Partially Implemented（阶段 0–5 已落地；dns-controller、`/metrics` 待实施）
- 日期：2026-07-20（实施记录更新：2026-07-22）
- 适用项目：ScootGate
- 目标版本：首个支持分布式模型路由与内置负载均衡的版本
- 本文性质：实现前设计基线 + 实施状态记录

## 0. 实施状态与冻结修订（2026-07-21）

阶段 0 审计结论为 ACCEPT，以下冻结决策已随阶段 0–5 实现落地，
以此为准解读后文（后文原始设计描述不再逐句改写）：

1. **配置模型一次性切换**：`[providers]` 已移除，替换为
   `[api]` + `[routing]` + `[credentials.*]` + `[backends.*]` + `[models.*]`；
   无兼容期、无双读。示例见 `scootgate.example.toml`。
2. **Anthropic 前端保留**：`POST /v1/messages` 保留为独立协议面
   `anthropic_messages`，与 `openai_compatible` 各自独立路由池；
   端点决定协议，无跨协议转换。
3. **入口 TLS 为可选项**：`[server.tls]`（cert/key）配置后 rustls 原生终止
   （最低 TLS 1.2，HTTP/1.1）；未配置为开发明文模式。
4. **上游 401/403 → 停用整个 backend**（而非仅冷却 target）：凭据级错误
   是 backend 级事实；客户端收 502，不透传 Provider 错误体。
5. **429 → throttled 冷却**（`throttle_cooldown_secs`），响应原样转发。
6. **安全改选边界**：仅 `DefinitelyNotSent`（连接建立失败、请求头未写出）
   允许至多一次改选；任何 `PossiblySent`（写出后失败、响应头短读）
   一律不改选、不重试，映射 502/504。
7. **熔断参数**：`half_open_max_requests` 固定为 1（单飞探活）；
   `max_pre_send_attempts` 上限 2。
8. **用量事件 schema 2 已实施**（public_model/backend_id/send_state/
   charge_state/token usage/first_byte_ms 等字段），由有界磁盘 outbox
   持久化后经 MQTT QoS 1 投递。
9. **负载算法**：默认 `weighted_p2c`（EWMA 首字节 + 在途数），
   `weighted_random` 为可配置降级项。
10. **暂缓项**（不在本次实现内，roadmap 已登记缺口）：dns-controller、
    `/metrics` 端点。
11. **阶段 4（snapshot 路由快照）已实施**（2026-07-21）：
    `[routing_source] mode = "snapshot"` 时本地 `[backends]`/`[models]`
    被禁止（严格互斥），路由数据由控制面版本化下发，schema=1、版本严格
    单调、快照整体校验后原子替换，坏快照保留旧表；凭据仍只经本地
    `[credentials]` 解析，控制面 token 经 `token_env` 提供；缓存文件
    （0600）供重启热加载；MQTT `{prefix}/routing/notify` 仅触发受认证
    重拉；状态继承按 backend 身份（id/protocol/origin/credential/容量）
    不变时整体保留 EWMA、熔断与在途状态；控制面失联超过
    `max_stale_secs` 转 unready 但旧表继续服务。
12. **阶段 5（非权威用量 outbox）已实施**（2026-07-22）：事件经有界
    内存队列移交 MQTT plane，先以 0600 原子文件持久化，再单事件 QoS 1
    投递，只有匹配 PUBACK 才删除；断线与重启保留稳定 `event_id` 重放。
    `[usage]` 固定 schema 2、`mqtt_outbox`、`authoritative = false` 和
    `drop_newest`，满盘或存储故障只丢新、累计计数并高优先级告警，
    绝不阻断 Provider 数据面。健康面暴露积压数量、字节、最老年龄和
    丢弃数。OpenAI 与 Anthropic 响应做 1 MiB 有界旁路解析，只记录
    Provider 原生 token usage；缺失时为 `null`，禁止字节估算。

验收证据：`tests/scootgate_integration.rs`（27 条进程级测试）与
`src/gate/routing/`、`src/gate/usage.rs` 单元测试；覆盖率 ≥ 80% 门禁。

## 1. 背景

ScootGate 需要以统一 AI API 面向客户端，并在多个分布式 ScootGate 节点上，将请求路由到十个以上的后端 API。系统不能依赖 Nginx、Envoy、Traefik 等外部 L7 反向代理完成应用层路由、TLS 终止或后端负载均衡。

当前实现只能根据请求路径选择固定 Provider，每类 Provider 只有一个上游地址和一份凭据；请求体中的 `model` 不参与路由，运行时也没有后端池、负载算法、并发容量、熔断或模型别名机制。因此，该能力不能通过简单增加多个 `upstream` 字段完成，必须建立明确的模型目录、后端目录和请求选择边界。

## 2. 目标状态

完成后，ScootGate 应具备以下能力：

1. 多个 ScootGate 节点可使用统一域名向客户端提供服务。
2. ScootGate 自行终止入口 TLS，不依赖外部 L7 反向代理。
3. 对外公开稳定的逻辑模型名，隐藏后端真实模型名和供应商差异。
4. 一个逻辑模型可以映射到多个后端 API 和不同的后端模型名。
5. 每个节点独立完成候选过滤、负载选择、并发保护和故障隔离。
6. 十个以上后端不引入请求热路径中的中心数据库、分布式锁或节点共识。
7. 配置错误、未知模型、无可用后端和凭据缺失都按 fail-closed 处理。
8. 请求可能已经到达后端后不得自动重试，避免重复生成和重复计费。
9. 路由、模型、后端和运行状态可观测，但日志和事件不得泄露凭据或提示词正文。
10. 路由配置可以版本化、校验后原子替换；正在执行的请求不受热更新破坏。

## 3. 非目标

首期明确不实现：

- 任意规则 DSL、正则表达式或脚本化路由。
- 跨协议自动转换，例如把 OpenAI 请求隐式转换为任意原生 Provider 协议。
- 请求发送后的通用重试、对冲请求或多后端并发竞速。
- 分布式请求热路径中的全局一致计数。
- 严格全局 QPS、Token 或金额配额；如未来需要，应由控制面发放额度租约。
- 自动发现互联网上的后端。
- 自动管理用户、套餐、账单或 API key 生命周期。
- 把本期用量事件作为权威计费账本。
- 首期支持 HTTP/2、HTTP/3 或 WebSocket。
- 将不同能力的模型静默视为等价模型。

## 4. 关键术语

- **公共模型（Public Model）**：客户端请求中使用的稳定模型名，例如 `chat-fast`。
- **后端（Backend）**：一个具体 API origin、协议、凭据引用和容量边界。
- **目标（Target）**：公共模型与某个后端真实模型的绑定。
- **候选池（Candidate Pool）**：某次请求完成协议、能力、健康和容量过滤后的目标集合。
- **安全改选（Safe Reselect）**：确认尚未向后端发送请求字节时，改选另一个目标。
- **在途请求（Inflight）**：已经为某后端保留、尚未完全结束的请求；流式请求直到连接结束才释放。
- **路由快照（Routing Snapshot）**：版本化、不可变并可原子替换的模型与后端路由数据。

## 5. 总体架构

```text
                    ┌──────────────────────────────┐
                    │  路由控制面 / 配置发布系统   │
                    │  版本化快照，不携带明文凭据  │
                    └──────────────┬───────────────┘
                                   │ HTTPS 拉取 + 版本通知
                                   ▼
统一域名 ─ DNS 多 A/AAAA（TTL 30 秒）
        │
        ├──────────► ScootGate A ─┐
        ├──────────► ScootGate B ─┼─► 本地模型路由 ─► 10+ 后端 API
        └──────────► ScootGate C ─┘      │
                                         ├─ 加权 P2C
                                         ├─ 在途容量
                                         ├─ 延迟 EWMA
                                         └─ 本地熔断
```

本文冻结 DNS 多 A/AAAA 为默认入口方案，并定义独立部署组件 `scootgate-dns-controller`：它每五秒通过私有管理网络探测节点 `/readyz`，连续三次失败后从 DNS 摘除，连续三次成功后恢复；DNS TTL 为 30 秒。控制器持有 DNS Provider 凭据，ScootGate 节点不持有。DNS 只完成节点发现，不解析或改写 HTTP，因此不属于应用层反向代理。Anycast 或平台 L4 Service 可以作为部署变体，但必须保持相同 readiness、排空和 TLS 契约。若连节点选择机制也不存在，则“分布式部署”和“单一入口地址”无法同时成立。

## 6. 核心设计决策

### 6.1 节点保持完整和无共享热状态

每个 ScootGate 节点都包含完整的 TLS、鉴权、模型路由、后端选择、熔断和流式转发能力。请求处理不依赖其他 ScootGate 节点，也不把请求转发给其他 ScootGate 节点。

以下状态只在节点本地维护：

- 后端在途请求数；
- 首包延迟 EWMA；
- 连续传输失败计数；
- 熔断和半开状态；
- 短期限流冷却时间；
- 负载选择随机状态。

生产模式下，以下状态来自版本化控制面；静态开发模式则从本地 TOML 编译同一结构：

- 公共模型目录；
- 后端目录；
- 模型到目标的映射；
- 权重和容量参数；
- 后端全局启用或禁用状态；
- 协议和能力声明。

### 6.2 统一前端协议

首期统一前端采用 OpenAI-compatible API：

- `POST /v1/chat/completions`
- `GET /v1/models`

`/v1/models` 只列出启用且至少存在一个配置目标的公共模型，不暴露后端 ID、后端真实模型名、origin 或凭据引用。

如保留 Anthropic Messages API，应拥有独立协议池和独立模型目录，不在首期自动进行协议互转。

### 6.3 公共模型与后端模型分离

客户端只看到公共模型。例如：

```text
chat-fast
  ├─ api_01 / fast-model-a
  ├─ api_02 / fast-model-a
  ├─ api_03 / fast-model-b
  └─ api_04 / fast-model-b
```

路由命中后，ScootGate 只改写请求 JSON 顶层的 `model` 字段，保留其他未知字段。改写后必须重新计算 `Content-Length`。禁止因为目标不支持某项能力而静默删除 `tools`、`response_format` 或其他请求字段。

`supports_stream`、`supports_tools` 和 `supports_json_schema` 定义在 target，而不是 backend：同一 API origin 上的不同真实模型可能具有不同能力。ScootGate 从请求体识别能力要求，只保留满足要求的目标；如果公共模型存在但没有能力匹配的目标，应返回稳定的 `400 unsupported_model_capability`，不能降级删除请求字段。

### 6.4 后端凭据与路由数据分离

路由配置只保存 `credential_ref`。实际凭据来自环境变量或只读挂载文件，不能出现在：

- 路由快照；
- 本地路由缓存；
- 日志；
- 健康响应；
- 用量事件；
- 错误消息。

节点应用新快照前必须确认所有被引用凭据都存在；缺失任意必需凭据时，整个新快照拒绝生效，继续保留上一份有效快照。

### 6.5 出站边界保持不变

“不依赖其他反向代理”指公共入口不依赖外部 L7 代理。后端出站仍强制经过配置的 HTTP CONNECT 或 SOCKS5 forward proxy，并继续使用专用服务身份和强制 TLS 校验；不得增加直连回落。该 forward proxy 不是公共入口反向代理，两者职责不能混淆。

分布式部署时，每个 ScootGate 节点可以通过部署模板获得本地或同区域的 forward proxy 地址，但请求失败时不能绕过该出口直接连接 Provider。

## 7. 请求处理流程

一条请求按以下顺序处理：

1. 接受 TLS 连接并执行入口并发限制。
2. 有界读取和校验 HTTP 请求头。
3. 验证客户端 API key，并获得 `tenant_id` 和 `key_id`。
4. 根据 method 和 path 完成端点分流。
5. `GET /v1/models` 不要求 `Content-Length` 或请求体，直接根据当前路由快照生成模型目录响应。
6. 只有 `POST /v1/chat/completions` 进入后续聊天请求流水线，并根据 `Content-Length` 有界读取请求体。
7. 解析顶层 JSON，要求 `model` 为非空字符串。
8. 在当前不可变路由快照中查找公共模型。
9. 根据协议、模型能力、启用状态、熔断状态和可用 permit 过滤候选。
10. 使用加权 P2C 从候选池选择目标。
11. 对选中后端执行原子 `try_acquire`；获取失败时移除该候选并重新选择，不能先检查后无条件增加计数。
12. 持有 permit 守卫后，将公共模型名改写为目标后端模型名。
13. 建立后端连接，必要时执行一次安全改选；`max_pre_send_attempts = 2` 表示包含首次尝试在内最多尝试两个目标。
14. 在任何 Provider 请求写入调用之前，将发送状态从 `DefinitelyNotSent` 单向转换为 `PossiblySent`。
15. 写入 Provider 请求头和请求体；进入 `PossiblySent` 后禁止自动重试，即使底层写入返回零字节或错误。
16. 转发响应头和响应体；流式连接固定使用当前后端。
17. 无论成功、失败或客户端取消，都释放 permit。
18. 写入结构化日志、指标和非权威用量事件。

一次请求从开始到安全改选必须共享同一个总 deadline，不能为每次候选重置超时预算。

发送状态必须由类型化结果表达，不能根据字符串错误或普通 `io::Error` 猜测：

```text
AttemptFailure::DefinitelyNotSent { stage, backend_id, source }
AttemptFailure::PossiblySent { stage, backend_id, source }
```

只有 `DefinitelyNotSent` 可以进入下一次目标选择；任何进入 Provider 写入函数的尝试都只能返回 `PossiblySent`。负责后端连接与请求交换的 `provider` 模块必须维护这个状态边界。

## 8. 加权 P2C 负载算法

### 8.1 选择步骤

```text
eligible = targets
  .filter(enabled)
  .filter(protocol matches)
  .filter(capabilities satisfied)
  .filter(circuit not open)
  .filter(semaphore has an available permit)

if eligible is empty:
    return 503 no_backend_available

if eligible has one item:
    reserve and select it

a = weighted_random(eligible)
b = weighted_random(eligible excluding a)

compare normalized_inflight(a, b)
if different: select lower normalized inflight
else compare ewma_first_byte_ms(a, b)
if different: select lower EWMA
else select a

if try_acquire(selected) fails:
    remove selected and repeat selection
else:
    return selected with owned permit
```

### 8.2 评分原则

- 归一化在途数使用整数交叉相乘比较：比较 `inflight_a * capacity_b` 与 `inflight_b * capacity_a`，避免浮点误差。
- 每个后端容量由 `tokio::sync::Semaphore` 或等价原子 permit 实现；评分只读当前已占用 permit，最终选择必须通过 `try_acquire` 原子占位。
- 延迟只采用首包延迟 EWMA，不使用总流式时长。固定 `alpha = 0.2`；第一次成功样本直接初始化 EWMA；尚无样本时使用配置的 `initial_first_byte_ms = 1000`。
- 新后端或从 open 恢复的后端使用 slow start：有效权重从配置权重的 10% 开始，在 `slow_start_secs` 内线性增长到 100%。
- 连续传输失败由熔断过滤处理，不再与延迟、在途数混成一个无量纲分数。
- 两个候选在归一化在途数和 EWMA 上完全相同时选择第一个加权样本；由于第一个样本本身按权重生成，因此不会引入固定 ID 偏置。
- 权重表示期望流量份额，不表示健康状态。
- 成本优先级不得直接与健康评分混在一起；如未来支持成本路由，应先分优先级池，再在同一优先级内负载。

### 8.3 为什么不使用简单轮询

简单轮询无法感知：

- 长时间 SSE 请求；
- 后端并发能力差异；
- 后端延迟差异；
- 临时熔断；
- 多个 ScootGate 节点同时从相同顺序开始产生的同步偏斜。

P2C 只需要节点本地状态，适合十个以上后端和分布式 ScootGate 节点。

## 9. 故障分类与处理

| 阶段或结果 | 当前请求是否改选 | 是否影响后端健康 | 客户端结果 |
| --- | --- | --- | --- |
| 配置或凭据缺失 | 不进入服务 | 新快照整体拒绝 | 节点保持旧配置或不就绪 |
| 未知或缺失模型 | 否 | 否 | `400` 或兼容格式的模型错误 |
| 无候选后端 | 否 | 否 | `503 no_backend_available` |
| DNS、连接或 TLS 在发送请求前失败 | 最多安全改选一次 | 是 | 改选失败后 `502` |
| 请求写入发生部分失败 | 否 | 是 | `502 ambiguous_upstream_state` |
| Provider 响应头超时 | 否 | 是 | `504` |
| `401/403` | 否 | 立即停用本地目标并告警 | 原状态透传或稳定映射 |
| `429` | 否 | 设置短期限流冷却，不计传输故障 | 透传 `429` |
| 普通业务 `4xx` | 否 | 否 | 透传 |
| Provider `5xx` | 否 | 记录失败率，不立即全局摘除 | 透传 |
| SSE 中途断开 | 否 | 记录模糊失败 | 关闭客户端流 |
| 客户端取消 | 否 | 否 | 立即关闭后端连接 |

### 9.1 熔断状态

每个后端至少有以下状态：

- `closed`：正常参与选择；
- `open`：冷却期内不参与选择；
- `half_open`：只允许一个试探请求；
- `throttled`：因 `429` 暂时降低或停止新选择，但不视为传输故障。

传输层故障作用于后端整体；模型不支持、模型 `404` 等错误应作用于具体目标，不能错误摘除该后端的其他模型。

### 9.2 安全改选状态机

- `DefinitelyNotSent` 只覆盖 DNS、forward proxy 连接、forward proxy TLS、CONNECT/SOCKS5 握手和 Provider TLS 握手。
- 调用任何写入 Provider HTTP 请求头或请求体的方法之前，状态必须先变为 `PossiblySent`。
- `PossiblySent` 包括部分写入、写入结果不明、响应头超时、读取失败和所有流式阶段。
- `max_pre_send_attempts = 2` 是总尝试次数，因此最多发生一次安全改选。
- 安全改选共享原始请求 deadline，并排除已经失败的 `backend_id`。
- 用量事件必须记录每次尝试的后端、失败阶段和最终发送状态。

## 10. 分布式一致性

### 10.1 不在请求热路径做全局协调

不同 ScootGate 节点不共享在途计数和熔断状态。这意味着：

- 负载分布是统计均衡，不是逐请求精确均衡；
- `max_inflight_per_node` 是单节点上限，不是全局上限；
- 某个后端全局容量需要按节点数量预留安全余量；
- 严格全局配额未来需要控制面租约，不能通过最终一致计数保证。

### 10.2 路由配置唯一来源

配置支持两种互斥模式：

- `static`：`backends` 和 `models` 必须存在于本地 TOML，适用于开发、测试和首期滚动部署；
- `snapshot`：本地 TOML 只能保留凭据引用，`backends` 和 `models` 必须来自版本化路由快照。

禁止同时声明本地路由数据和 `snapshot` 模式，也不存在字段级合并或优先级覆盖。本文完整示例使用 `static`；生产动态配置阶段切换为 `snapshot`。

`snapshot` 模式至少需要：

```toml
[routing_source]
mode = "snapshot"
snapshot_url = "https://control.example.com/api/gate/routing-snapshot"
token_env = "SCOOTGATE_CONTROL_TOKEN"
cache_path = "./data/routing-snapshot.json"
poll_interval_secs = 30
max_stale_secs = 300
```

### 10.3 路由快照

路由快照必须：

- 带单调递增 `version`；
- 有明确 schema 版本；
- 完整描述所有公共模型、后端和目标；
- 不携带明文凭据；
- 有最大响应体限制；
- 校验成功后一次性编译并原子替换；
- 旧版本、重复 ID、未知引用、空目标池、非法 URL 或越界参数整体拒绝；
- 缓存写入使用原子替换；
- 正在处理的请求继续持有旧快照，直到请求结束。

节点健康状态不随路由快照替换丢失；相同 `backend_id` 应尽量继承本地 EWMA 和熔断状态，地址或凭据引用变化时则重置对应状态。

## 11. 入口 TLS 与统一域名

由于不依赖外部 L7 反向代理，ScootGate 必须增加原生 TLS 入口：

- 使用 rustls；
- 最低 TLS 1.2；
- 证书与私钥通过只读文件加载；
- 支持安全重载证书，失败时继续使用上一份有效证书；
- 不允许跳过客户端到 ScootGate 的 TLS；
- 管理和健康端口与公共 API 端口分离；
- 首期只支持 HTTP/1.1；
- 保留现有请求头大小、读取超时和并发上限。

默认部署使用 DNS 多 A/AAAA 和 `scootgate-dns-controller`：

- TTL 固定为 30 秒；
- readiness 连续三次失败后摘除，连续三次成功后加入；
- 控制器只通过允许的管理网 CIDR 访问节点健康端口，并使用 DNS Provider API 原子更新记录集合；
- 节点收到停机信号后先把 readiness 置为失败，等待至少一个 DNS TTL，再停止接受新连接；
- 已建立连接继续在 `grace_period_secs` 内排空；
- 所有节点使用同一公共域名证书，证书由部署系统以只读文件分发并滚动轮换；
- readiness 只有在 TLS、授权数据和路由数据有效，且至少一个公共模型存在候选目标时才返回成功。

健康 listener 必须绑定节点私有管理地址或 `0.0.0.0` 加允许网段限制，不能只绑定 loopback，否则远端 DNS 控制器无法探测。健康端口不得暴露到公网。

Anycast、L4 Service 或 VIP 可以替换 DNS，但必须满足相同的健康摘除、连接排空和证书契约。本文不把 VIP 选主或 BGP 控制嵌入 ScootGate 业务进程。

## 12. 配置模型

### 12.1 顶层结构

```toml
instance_id = "scootgate-node-01"

[server]
[server.tls]
[health]
[api]
[auth]
[egress]
[routing_source]
[routing]
[routing.load_balancing]
[routing.circuit_breaker]
[credentials.*]
[backends.*]
[models.*]
[[models.*.targets]]
[usage]
[mqtt]
[shutdown]
[log]
```

### 12.2 启动校验

启动或应用新快照时必须验证：

1. 所有 ID 非空且符合稳定字符集。
2. 每个目标引用存在的后端。
3. 每个后端引用存在的凭据。
4. 每个公共模型至少有一个目标。
5. 目标协议与公共模型协议一致。
6. 权重、并发数、超时和冷却时间处于允许范围。
7. upstream 只允许 `https`，开发模式下显式允许 loopback `http`。
8. upstream 不允许嵌入用户名、密码、query 或 fragment。
9. 不允许两个后端拥有相同 ID。
10. 不允许未知配置字段。
11. 公共模型名和真实模型名不能为空。
12. TLS 证书和私钥必须形成有效配对。
13. `static` 与 `snapshot` 路由来源互斥，不能合并。
14. 目标能力必须定义在 target，后端级配置不能代替模型级能力声明。

## 13. 推荐配置示例

以下示例展示十二个后端和三个公共模型。环境变量由部署系统注入，文件内不保存真实密钥。

```toml
instance_id = "scootgate-cn-east-01"

[server]
listen = "0.0.0.0:8443"
max_concurrent_requests = 4096
request_head_timeout_ms = 5000

[server.tls]
cert_path = "/etc/scootgate/tls/server.crt"
key_path = "/etc/scootgate/tls/server.key"
min_version = "1.2"

[health]
listen = "0.0.0.0:9091"
max_concurrent_requests = 64
request_head_timeout_ms = 3000
allowed_cidrs = ["10.20.0.0/16"]

[api]
max_request_body_bytes = 2097152
request_body_timeout_ms = 15000
response_head_timeout_ms = 30000
stream_idle_timeout_ms = 300000

[auth]
snapshot_url = "https://control.example.com/api/gate/auth-snapshot"
token_env = "SCOOTGATE_CONTROL_TOKEN"
cache_path = "./data/auth-snapshot.json"
poll_interval_secs = 30
max_stale_secs = 300

[egress]
kind = "http_connect"
addr = "forward-proxy.internal:8443"
username_env = "SCOOTGATE_EGRESS_USERNAME"
password_env = "SCOOTGATE_EGRESS_PASSWORD"
tls = true
connect_timeout_ms = 10000

[routing_source]
mode = "static"

[routing]
unknown_model = "reject"
missing_model = "reject"
# 包含首次尝试，因此最多安全改选一次
max_pre_send_attempts = 2

[routing.load_balancing]
algorithm = "weighted_p2c"
use_inflight = true
use_ewma_first_byte = true
ewma_alpha = 0.2
initial_first_byte_ms = 1000
slow_start_secs = 30

[routing.circuit_breaker]
failure_threshold = 3
failure_window_secs = 30
cooldown_secs = 30
half_open_max_requests = 1
throttle_cooldown_secs = 10

[credentials.api_01]
env = "SCOOTGATE_API_01_KEY"
[credentials.api_02]
env = "SCOOTGATE_API_02_KEY"
[credentials.api_03]
env = "SCOOTGATE_API_03_KEY"
[credentials.api_04]
env = "SCOOTGATE_API_04_KEY"
[credentials.api_05]
env = "SCOOTGATE_API_05_KEY"
[credentials.api_06]
env = "SCOOTGATE_API_06_KEY"
[credentials.api_07]
env = "SCOOTGATE_API_07_KEY"
[credentials.api_08]
env = "SCOOTGATE_API_08_KEY"
[credentials.api_09]
env = "SCOOTGATE_API_09_KEY"
[credentials.api_10]
env = "SCOOTGATE_API_10_KEY"
[credentials.api_11]
env = "SCOOTGATE_API_11_KEY"
[credentials.api_12]
env = "SCOOTGATE_API_12_KEY"

[backends.api_01]
protocol = "openai_compatible"
upstream = "https://api-01.example.com"
credential_ref = "api_01"
max_inflight_per_node = 64

[backends.api_02]
protocol = "openai_compatible"
upstream = "https://api-02.example.com"
credential_ref = "api_02"
max_inflight_per_node = 64

[backends.api_03]
protocol = "openai_compatible"
upstream = "https://api-03.example.com"
credential_ref = "api_03"
max_inflight_per_node = 64

[backends.api_04]
protocol = "openai_compatible"
upstream = "https://api-04.example.com"
credential_ref = "api_04"
max_inflight_per_node = 64

[backends.api_05]
protocol = "openai_compatible"
upstream = "https://api-05.example.com"
credential_ref = "api_05"
max_inflight_per_node = 32

[backends.api_06]
protocol = "openai_compatible"
upstream = "https://api-06.example.com"
credential_ref = "api_06"
max_inflight_per_node = 32

[backends.api_07]
protocol = "openai_compatible"
upstream = "https://api-07.example.com"
credential_ref = "api_07"
max_inflight_per_node = 32

[backends.api_08]
protocol = "openai_compatible"
upstream = "https://api-08.example.com"
credential_ref = "api_08"
max_inflight_per_node = 32

[backends.api_09]
protocol = "openai_compatible"
upstream = "https://api-09.example.com"
credential_ref = "api_09"
max_inflight_per_node = 16

[backends.api_10]
protocol = "openai_compatible"
upstream = "https://api-10.example.com"
credential_ref = "api_10"
max_inflight_per_node = 16

[backends.api_11]
protocol = "openai_compatible"
upstream = "https://api-11.example.com"
credential_ref = "api_11"
max_inflight_per_node = 16

[backends.api_12]
protocol = "openai_compatible"
upstream = "https://api-12.example.com"
credential_ref = "api_12"
max_inflight_per_node = 16

[models."chat-fast"]
protocol = "openai_compatible"

[[models."chat-fast".targets]]
backend = "api_01"
upstream_model = "fast-model-a"
weight = 100
supports_stream = true
supports_tools = true
supports_json_schema = true

[[models."chat-fast".targets]]
backend = "api_02"
upstream_model = "fast-model-a"
weight = 100
supports_stream = true
supports_tools = true
supports_json_schema = true

[[models."chat-fast".targets]]
backend = "api_03"
upstream_model = "fast-model-b"
weight = 80
supports_stream = true
supports_tools = true
supports_json_schema = false

[[models."chat-fast".targets]]
backend = "api_04"
upstream_model = "fast-model-b"
weight = 80
supports_stream = true
supports_tools = false
supports_json_schema = false

[models."chat-smart"]
protocol = "openai_compatible"

[[models."chat-smart".targets]]
backend = "api_05"
upstream_model = "smart-model-a"
weight = 100
supports_stream = true
supports_tools = true
supports_json_schema = true

[[models."chat-smart".targets]]
backend = "api_06"
upstream_model = "smart-model-a"
weight = 100
supports_stream = true
supports_tools = true
supports_json_schema = true

[[models."chat-smart".targets]]
backend = "api_07"
upstream_model = "smart-model-b"
weight = 80
supports_stream = true
supports_tools = true
supports_json_schema = true

[[models."chat-smart".targets]]
backend = "api_08"
upstream_model = "smart-model-b"
weight = 80
supports_stream = true
supports_tools = true
supports_json_schema = false

[models."chat-reasoning"]
protocol = "openai_compatible"

[[models."chat-reasoning".targets]]
backend = "api_09"
upstream_model = "reasoning-model-a"
weight = 100
supports_stream = true
supports_tools = true
supports_json_schema = true

[[models."chat-reasoning".targets]]
backend = "api_10"
upstream_model = "reasoning-model-a"
weight = 100
supports_stream = true
supports_tools = true
supports_json_schema = true

[[models."chat-reasoning".targets]]
backend = "api_11"
upstream_model = "reasoning-model-b"
weight = 80
supports_stream = true
supports_tools = true
supports_json_schema = true

[[models."chat-reasoning".targets]]
backend = "api_12"
upstream_model = "reasoning-model-b"
weight = 80
supports_stream = true
supports_tools = true
supports_json_schema = true

[usage]
schema = 2
delivery = "mqtt_outbox"
authoritative = false
outbox_path = "./data/usage-outbox"
max_outbox_bytes = 1073741824
flush_interval_ms = 500
on_full = "drop_newest"

[mqtt]
broker = "mqtts://mqtt.example.com:8883"
username_env = "SCOOTGATE_MQTT_USERNAME"
password_env = "SCOOTGATE_MQTT_PASSWORD"
topic_prefix = "scootgate"
queue_capacity = 8192

[shutdown]
grace_period_secs = 60

[log]
level = "info"
format = "json"
include_backend_id = true
include_model = true
```

## 14. 建议代码边界

为避免继续扩大单个 API 文件，建议形成以下模块边界：

```text
src/
  ingress/
    mod.rs
    tls.rs
    request.rs
  routing/
    mod.rs
    config.rs
    snapshot.rs
    model.rs
    backend.rs
    balancer.rs
    circuit.rs
  provider/
    mod.rs
    attempt.rs
    openai_compatible.rs
  usage/
    mod.rs
    event.rs
    outbox.rs
```

模块责任：

- `ingress`：TLS、HTTP framing、超时和入口并发限制。
- `routing::config`：配置反序列化和静态校验。
- `routing::snapshot`：不可变编译结果、版本和原子替换。
- `routing::model`：公共模型、能力要求和目标映射。
- `routing::backend`：后端静态定义和运行时状态。
- `routing::balancer`：加权 P2C，不负责重试。
- `routing::circuit`：失败分类、熔断、半开和冷却。
- `provider::attempt`：维护 `DefinitelyNotSent` / `PossiblySent` 类型状态和安全改选边界。
- `provider`：协议特定请求构造、模型字段改写和响应处理。
- `usage`：事件 schema、持久化 outbox 和异步投递。

不得创建一个同时承担解析、鉴权、路由、选择、连接、重试和计费的万能 `GatewayManager`。

## 15. 用量事件 schema v2

建议事件至少包含：

```json
{
  "schema": 2,
  "event_id": "node-epoch-sequence",
  "instance_id": "scootgate-cn-east-01",
  "tenant_id": "tenant-1",
  "key_id": "key-1",
  "public_model": "chat-fast",
  "upstream_model": "fast-model-a",
  "backend_id": "api_01",
  "provider_protocol": "openai_compatible",
  "path": "/v1/chat/completions",
  "status": 200,
  "outcome": "relayed",
  "selection_attempts": 1,
  "attempted_backend_ids": ["api_01"],
  "failure_stage": null,
  "send_state": "response_received",
  "charge_state": "provider_reported",
  "prompt_tokens": 120,
  "completion_tokens": 80,
  "request_body_bytes": 1024,
  "response_body_bytes": 4096,
  "first_byte_ms": 220,
  "duration_ms": 1800,
  "ts_unix_ms": 1784544000000
}
```

不得包含：

- 客户端原始 API key；
- Provider API key；
- Authorization header；
- prompt、messages、tools 参数正文；
- 完整 Provider URL query；
- TLS 私钥或证书内容。

`send_state` 至少区分 `definitely_not_sent`、`possibly_sent` 和 `response_received`；`charge_state` 至少区分 `not_sent`、`unknown` 和 `provider_reported`。Provider 未返回 token usage 时，token 字段必须为 `null`，不能从字节数估算。

本期固定 `authoritative = false`：事件只用于观测，不作为计费真相。outbox 满时按 `drop_newest` 处理，数据面继续服务并产生高优先级告警。若未来需要权威计费，必须另立设计，在进入 `PossiblySent` 前持久化预留 WAL 记录，并在崩溃恢复后把未完成记录标记为 `charge_state = unknown`；不能把本期事件直接升级为计费真相。

当前纯内存队列也只能作为非权威观测通道。

## 16. 可观测性

每个节点至少提供以下指标：

- 每个公共模型的请求数、状态码和并发数；
- 每个后端的选择次数和有效权重；
- 每个后端的当前在途数与上限；
- 每个后端的首包延迟 EWMA；
- 安全改选次数；
- 连接、TLS、写入、响应头和流式阶段失败数；
- `429`、`401/403` 和 `5xx` 数；
- 熔断打开、半开、恢复和限流冷却次数；
- 无候选后端次数；
- 配置快照版本、应用成功和拒绝次数；
- 用量 outbox 积压数量、字节数和最老事件年龄。

结构化日志必须携带统一 `request_id`，但不得默认记录请求体。

## 17. 安全边界

1. 公共入口必须使用 TLS。
2. Provider TLS 校验默认强制开启，不提供全局跳过开关。
3. 配置中的开发期明文 upstream 只能是 loopback，生产配置拒绝。
4. 后端凭据仅由环境变量或只读文件提供。
5. 错误响应不能暴露后端 origin、凭据引用或内部失败堆栈。
6. 模型路由不得绕过客户端授权。
7. 路由快照通知不能直接修改状态，只能触发受认证的完整拉取。
8. 新快照应用失败时保留旧快照，不能进入部分更新状态。
9. 所有请求大小、请求头、读取时间、并发和 outbox 磁盘占用都有硬上限。
10. 任何重试都必须能证明尚未发送 Provider 请求字节。

## 18. 测试与验收矩阵

### 18.1 单元测试

- 完整配置和最小配置解析。
- 未知字段、重复 ID、未知引用、空池和非法 URL 拒绝。
- 模型精确匹配和未知模型拒绝。
- 请求模型字段改写并保留未知 JSON 字段。
- 能力过滤。
- 固定随机种子执行 100,000 次加权抽样，每个目标观测份额与归一化权重的偏差不超过 3 个百分点。
- P2C 优先选择较低归一化在途数。
- 在途守卫在成功、错误、超时和取消时都释放。
- 熔断状态转换和 half-open 单飞。
- 快照旧版本、非法版本和原子替换。
- 凭据不进入 Debug、日志和序列化结果。

### 18.2 进程级集成测试

- 一个公共模型负载到多个真实监听后端。
- 使用一个公共模型绑定十二个健康、同容量、同首包延迟的测试后端；固定随机种子和至少 100,000 个非流式请求下，每个后端观测份额与归一化权重偏差不超过 3 个百分点。
- 任意时刻每个后端观测在途数不得超过 `max_inflight_per_node`。
- 某个后端首包延迟稳定为同池健康节点五倍时，EWMA 预热后其选择份额应低于同权健康节点的 50%，且不影响权重较高的其他健康节点继续接流量。
- 后端达到 `max_inflight_per_node` 后不再接收新请求。
- 连接前失败只进行一次安全改选。
- 部分写入、响应头超时和 SSE 中断不重试。
- 熔断后后端不参与选择，冷却后仅一个 half-open 请求。
- `429` 触发后续短期冷却但不重试当前请求。
- 配置热替换不终止旧快照上的进行中请求。
- 无效新快照不覆盖旧快照。
- TLS 入口拒绝 TLS 1.1、明文 HTTP 和畸形握手；使用配置证书信任根的 TLS 1.2/1.3 客户端可以成功连接。
- `/v1/models` 只返回公共模型。
- 日志和 MQTT/outbox 中不存在原始凭据或请求正文。
- 使用假 DNS Provider API 验证：三次 readiness 失败后记录集合移除节点，三次成功后恢复；更新失败不得丢失原有健康节点记录。

### 18.3 压力与故障测试

- 至少三节点、十二后端、流式与非流式混合压测。
- 单后端慢延迟、拒绝连接、TLS 失败、随机断流和 `429` 注入。
- 节点滚动重启和路由快照连续升级。
- 所有后端不可用时稳定返回 `503`，不出现直连旁路或无限重试。
- 非权威 outbox 达到磁盘上限时丢弃新事件并告警，但数据面继续服务。

### 18.4 合入门禁

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo audit
cargo test --locked
cargo llvm-cov --locked --all-targets --summary-only --fail-under-lines 80
cargo build --release --locked
git diff --check
```

## 19. 实施阶段

### 阶段 0：冻结契约

- 确认统一前端协议。
- 确认公共模型命名规则。
- 确认后端是否全部兼容同一协议。
- 冻结 `scootgate-dns-controller` 的 DNS Provider 接口、管理网 CIDR 和部署责任方。
- 确认各部署区域使用的强制 forward proxy endpoint。
- 确认用量事件是否承担计费真相。

### 阶段 1：入口与配置骨架

- 原生 TLS listener。
- 新配置结构和完整启动校验。
- 后端目录、凭据引用和公共模型目录。
- `/v1/models`。
- 用旧单后端配置迁移测试覆盖新结构。

### 阶段 2：模型路由和负载

- 请求体模型解析与改写。
- 能力过滤。
- 在途计数和 RAII 释放。
- 加权 P2C 和 slow start。
- 无候选错误语义。

### 阶段 3：故障隔离

- 失败阶段分类。
- 发送前安全改选。
- 熔断、half-open 和限流冷却。
- 流式取消和模糊失败语义。
- 每后端指标。

### 阶段 4：分布式配置

- 版本化路由快照。
- 原子编译与替换。
- 本地缓存和版本通知。
- 旧状态继承规则。
- 多节点滚动升级验证。

### 阶段 5：观测事件 outbox

- schema v2。
- 本地 outbox。
- 非权威重放、去重和磁盘边界。
- 积压监控与恢复测试。

## 20. 迁移策略

当前项目尚处于独立仓库初始阶段，建议在首次稳定发布前一次性切换到新的 `backends`、`models` 和 `credentials` 配置模型，不长期同时维护两套配置解析器。

迁移步骤：

1. 把现有单 Provider 配置转换为一个 `backend`。
2. 为现有后端建立一个公共模型或显式默认模型集合。
3. 将明文 Provider key 改为 `credential_ref`。
4. 使用单后端目标验证行为与当前版本一致。
5. 再逐个增加后端、权重和容量。
6. 最后开启动态路由快照。

如发布后必须兼容旧配置，应只提供一个版本周期的显式迁移模式，并在启动日志中输出弃用警告；不能静默猜测旧配置含义。

## 21. 回滚策略

- 新路由快照应用失败：继续使用上一份有效快照。
- 新版本代码出现问题：回滚二进制和配置，旧快照缓存保持可读。
- 单后端异常：控制面发布禁用该后端的新快照。
- 负载算法异常：配置切换到 `weighted_random` 作为简化降级策略；不得退回固定顺序遍历故障节点。
- 非权威 outbox 故障：数据面继续有界运行并告警，丢弃计数必须可观测。
- TLS 证书重载失败：继续使用上一份有效证书并告警。

## 22. 验收标准

只有同时满足以下条件，能力才算完成：

1. 同一部署可以注册至少十二个后端，且模型池不受四目标等示例规模硬编码限制。
2. 使用十二目标测试池时，各目标份额满足 3 个百分点容差，且任何后端不超过配置的在途上限。
3. 三个以上 ScootGate 节点不依赖共享热状态即可并发工作。
4. 五倍首包延迟的后端在 EWMA 预热后，选择份额低于同权健康节点的 50%。
5. 故障后端在第三次连续发送前失败后，一秒内进入 open，并在 30±1 秒内不参与选择；随后只允许一个 half-open 请求。
6. 任何 `PossiblySent` 请求都不自动重试。
7. 未知模型、无候选、配置错误和凭据缺失全部 fail-closed。
8. 路由热更新不会中断进行中的流式请求。
9. 公共 API 不泄露后端真实地址和凭据。
10. 原生 TLS、健康隔离、并发上限和慢请求保护通过进程级测试。
11. 结构化日志和用量事件能定位公共模型、后端、发送状态和失败阶段。
12. 非权威 outbox 满盘时按 `drop_newest` 继续服务，并准确增加丢弃计数和告警。
13. 代码覆盖率和仓库质量门禁全部通过。
14. README、示例配置和本开发草案与最终实现一致。

## 23. 待确认决策

开始实现前仍需明确：

1. 十个以上后端是否全部为 OpenAI-compatible API。
2. 是否需要保留 Anthropic Messages 前端入口。
3. 公共模型是否允许改写为不同后端模型名。
4. `scootgate-dns-controller` 对接哪一种 DNS Provider API。
5. 各区域的管理网 CIDR、强制 forward proxy 地址和容量边界。
6. `429` 是否根据 `Retry-After` 调整冷却时间。
7. 是否需要按租户限制可见或可用公共模型。
8. 是否存在必须严格执行的全局 Provider 配额。

路由来源已经冻结为“首期 static、后续 snapshot，二者严格互斥”；后端出站已经冻结为强制 forward proxy、不得直连回落。其余未确认问题不妨碍配置解析和本地负载核心的开发，但会影响协议适配、可靠事件和全局容量阶段的最终边界。

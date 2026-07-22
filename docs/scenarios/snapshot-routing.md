# Snapshot 多节点动态路由

本场景在多个 ScootGate 节点上集中管理 backends/models。节点本地只保存
Provider 凭据引用的实际值，控制面通过版本化快照下发路由数据。

## 1. 拓扑与职责

```text
                    ┌────────────────────────────────┐
                    │ 控制面                          │
                    │ auth snapshot / routing snapshot│
                    └──────────────┬─────────────────┘
                                   │ HTTPS（Bearer）
               ┌───────────────────┴───────────────────┐
               ▼                                       ▼
        ScootGate prod-a                        ScootGate prod-b
        local credentials                      local credentials
               │                                       │
               └──────────────► egress proxy ◄─────────┘
                                   │
                                   ▼
                                Providers

MQTT routing/notify：只提示版本，不携带路由内容
```

控制面负责：

- 生成完整、严格递增的路由快照；
- 只下发 `credential_ref`，不持有或下发 Provider key；
- 为 `since` 查询返回最新版本或 304；
- 快照发布后可发送 MQTT 通知加速拉取。

节点负责：

- 从本地环境／文件解析 credential；
- 校验并原子替换完整路由表；
- 拒绝旧版本、未知引用与非法协议组合；
- 控制面超期不可达时转 unready，但继续服务最后有效表。

## 2. 节点完整配置

下载：[snapshot-node.toml](../examples/snapshot-node.toml)

```toml
{{#include ../examples/snapshot-node.toml}}
```

注意此配置没有 `[backends]` 与 `[models]`。snapshot 模式声明任何本地
backend/model 都会启动失败，不存在本地与远端合并。

在进程管理器中注入路由控制面 token：

```bash
export SCOOTGATE_ROUTING_TOKEN='REPLACE_WITH_ROUTING_CONTROL_PLANE_TOKEN'
scootgate --config /etc/scootgate/scootgate.toml
```

生产环境不要在交互式 shell 中导出真实 token；应由 secret manager 注入进程环境。

## 3. 初始路由快照

版本 41 提供两个 OpenAI-compatible target 和一个 Anthropic target：

下载：[routing-snapshot-v41.json](../examples/routing-snapshot-v41.json)

```json
{{#include ../examples/routing-snapshot-v41.json}}
```

控制面接口：

```http
GET /v1/scootgate/routing-snapshot?since=0
Authorization: Bearer REPLACE_WITH_ROUTING_CONTROL_PLANE_TOKEN
```

响应：

```http
HTTP/1.1 200 OK
Content-Type: application/json

{完整版本 41 快照}
```

若节点请求 `since=41` 且没有更新，返回：

```http
HTTP/1.1 304 Not Modified
Content-Length: 0
```

成功的 200 或 304 都刷新 control-plane freshness。网络错误、401、非法 JSON
或编译失败都不会刷新版本，也不会覆盖旧表。

## 4. 冷启动顺序

1. 节点加载授权缓存；没有则保持 unready；
2. 节点加载路由缓存；没有则 API 返回 503 `not_ready`；
3. auth 与 routing poller 分别拉取控制面；
4. 两份有效快照都加载后 `/readyz` 返回 200；
5. 流量入口才把节点加入服务集合。

示例健康响应：

```json
{
  "service": "scootgate",
  "instance_id": "scootgate-prod-b",
  "version": "0.1.0",
  "status": "ready",
  "ready": true,
  "auth_snapshot_version": 7,
  "routing_snapshot_version": 41,
  "usage_outbox": {
    "pending_events": 0,
    "pending_bytes": 0,
    "dropped_events": 0,
    "oldest_event_age_secs": null
  }
}
```

## 5. 热更新权重

版本 42 把备用 OpenAI-compatible target 从权重 40 提高到 100：

下载：[routing-snapshot-v42.json](../examples/routing-snapshot-v42.json)

```json
{{#include ../examples/routing-snapshot-v42.json}}
```

推荐发布顺序：

1. 控制面先把版本 42 设为当前完整快照；
2. 再向 `scootgate/prod/routing/notify` 发布 QoS 1 消息：

   ```json
   {"version": 42}
   ```

3. 节点收到通知后等待 500ms 合并突发，再用 bearer token 拉取完整快照；
4. `/healthz` 中 `routing_snapshot_version` 变为 42；
5. 观察两个 target 的选择量、EWMA、429 与熔断状态。

通知只是一种加速。消息丢失时，30 秒轮询仍会获取新版本；通知不能直接改状态。

## 6. 状态继承与请求一致性

版本 41 → 42 只修改 target 权重，三个 backend 的 id、协议、origin、
credential_ref 与容量不变，因此节点保留其：

- 在途计数；
- EWMA 首包延迟；
- 熔断与 half-open 状态；
- 429 冷却；
- 因 401/403 产生的 disabled 状态。

若上述 backend 身份字段任一变化，则创建新 runtime 状态。

每个请求在开始时固定一个 `Arc<RoutingTable>`。更新后：

- 新请求使用版本 42；
- 进行中的请求继续使用版本 41；
- 不会在一次流式响应中跨版本换 backend。

## 7. 回滚

版本号必须严格递增，不能重新发布 41。回滚版本 42 的内容时：

1. 复制版本 41 的 backends/models 内容；
2. 把版本号设为 43；
3. 先发布完整版本 43；
4. 再发送 `{"version":43}` 通知；
5. 确认所有节点健康面已切换。

这保证乱序、重复或延迟消息不会让节点状态倒退。

## 8. 故障与恢复

| 故障 | 节点行为 | 恢复 |
| --- | --- | --- |
| 快照引用未知 credential | 整份拒绝，继续版本 41 | 发布更高版本的有效完整快照 |
| schema 不是 1 | 整份拒绝 | 修正 schema 并提高版本 |
| 收到版本 40/41 通知 | 忽略，不拉取旧状态 | 无需操作 |
| MQTT 断线 | 轮询继续，数据面不受阻 | 重连后恢复通知 |
| 控制面短暂不可达 | 旧表继续服务，仍 ready | 成功 200/304 后刷新 freshness |
| 超过 300 秒不可达 | 旧表继续服务，`/readyz` 非 200 | 拉取成功后自动恢复 ready |
| 新版本编译失败后发布 43 | 版本 41 保留直到 43 成功 | 原子切到 43 |

## 9. 多节点验收

对每个节点分别确认：

- `auth_snapshot_version` 与 `routing_snapshot_version` 达到目标；
- `/readyz` 为 200 后才加入入口；
- 版本更新期间持续请求无中断；
- 坏版本从未出现在健康面；
- 控制面超期时节点被入口摘除；
- MQTT/outbox 不包含 Provider key、客户端 key 或请求正文；
- 任一节点退出只损失容量，不影响其他节点路由。

# ScootGate

ScootGate 是独立部署、默认拒绝（fail-closed）的 AI Provider API 网关。
它消费控制面下发的授权与路由快照，强制所有 Provider 流量经上游代理出站，
并提供 OpenAI 与 Anthropic 兼容入口。

项目优先保证授权、出口与计费副作用边界正确：鉴权、代理出口或 Provider TLS
校验失败时不会回落直连；请求可能到达 Provider 后不会自动重试；客户端凭据、
Provider 凭据以及请求正文不会进入日志或用量事件。

## 文档导航

- [生产最佳实践](best-practices.md)：安全边界、容量、发布、监控与故障演练。
- [完整场景](scenarios/index.md)：可复制的 static 与 snapshot 生产部署。
- [项目画像与方向](roadmap.md)：项目目标、非目标铁律、当前能力与验收矩阵。
- [模型路由与负载均衡开发草案](model-routing-load-balancing-draft.md)：
  分布式路由、负载均衡、故障隔离、快照与用量 outbox 的设计基线。
- [仓库 README](https://github.com/scootship/scootgate#readme)：
  本地运行、配置模型、容器和质量门禁。

## 本地预览

安装 [mdBook](https://rust-lang.github.io/mdBook/) 后运行：

```bash
mdbook serve --open
```

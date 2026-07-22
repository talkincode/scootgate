# ScootGate

ScootGate 是独立部署、默认拒绝（fail-closed）的 AI Provider API 网关。
它消费控制面下发的授权与路由快照，强制所有 Provider 流量经上游代理出站，
并提供 OpenAI 与 Anthropic 兼容入口。

项目优先保证授权、出口与计费副作用边界正确：

- 鉴权、代理出口或 Provider TLS 校验失败时不回落直连；
- 请求可能到达 Provider 后不自动重试；
- 客户端凭据、Provider 凭据和请求正文不进入日志或用量事件；
- 路由快照校验后原子生效，坏版本保留最后一份有效配置。

## 本站内容

本站只发布面向使用者和集成方的稳定文档：

- **功能手册**：安装启动、配置、模型路由、故障隔离、用量 outbox 和运维；
- **完整场景**：可复制的 static 与 snapshot 生产部署；
- **协议规范**：客户端 HTTP API、控制面快照、MQTT 用量事件和健康接口。

各页面以可观察行为和稳定集成契约为边界，不把实现过程作为软件使用契约。

## 从哪里开始

1. 首次使用：阅读[快速开始](manual/getting-started.md)；
2. 准备生产配置：阅读[配置参考](manual/configuration.md)与
   [生产最佳实践](best-practices.md)；
3. 对接控制面或 MQTT：直接进入[协议规范](protocols/control-plane.md)；
4. 复制完整部署：选择 [Static](scenarios/static-production.md) 或
   [Snapshot](scenarios/snapshot-routing.md) 场景。

## 本地预览

安装 [mdBook](https://rust-lang.github.io/mdBook/) 后，在仓库根目录运行：

```bash
mdbook serve --open
```

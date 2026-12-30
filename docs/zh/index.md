# AgentCD 文档

外部 AI Agent 通过 MCP、CLI 或 HTTP 发现 Kubernetes 无状态应用，预览发布，在会话中断后继续处理任务。先体验[交互演示](https://samuelsupe.github.io/AgentCD/zh/#demo)，或跟随[快速开始](quickstart.md)完成首次发布。

## 接入 Agent

1. 新环境按[安装指南](operations.md)部署，也可先启动[一次性演示集群](quickstart.md)。
2. 为 Agent 配置独立的受限身份，提供 [MCP Skill](../../skills/agentcd-mcp/SKILL.md) 或 [CLI Skill](../../skills/agentcd-cli/SKILL.md)。[开发分支 API 参考](api.md)介绍 15 个默认工具、27 个角色扩展（共 42 个工具）、41 个 HTTP 操作，以及丢失响应的处理方式。
3. 将 Agent 单独连接到观测平台，约定信号、最低样本量、业务目标与可执行的恢复动作。原始数据和查询凭据留在外部。

## 执行发布与恢复

| 目标 | 阅读指南 |
| --- | --- |
| 登记 CI 制品、轮询 OCI 标签或接管单/多端口及 `LoadBalancer` 基线 | [制品与接管](onboarding.md) |
| 将已核实的紧急更新登记为稳定版，无需重启 Pod | [重新确认已接管应用的基线](onboarding.md#重新确认已接管应用的基线) |
| 核对下载制品的初始化容器和主容器使用的版本 | [与初始化容器共享制品版本](onboarding.md#与初始化容器共享制品版本) |
| 单独审批新增的启动探针或只读 Secret 挂载 | [核准已接管应用的模板变更（尚未发布）](api.md#核准已接管应用的模板变更) |
| 发现环境、配置生命周期钩子、连续发布、转正与历史回退 | [应用生命周期](applications.md) |
| 判断灰度与蓝绿门禁，记录外部证据 | [渐进式发布](progressive-delivery.md) |
| 接管、运行模板、核对副作用与交还 | [独立操作与控制权](workflows.md) |
| 从收件箱续办、独立评审与任务移交 | [Agent 协作与审批](autonomy.md) |

## 运维平台

- [保留、事件与漂移](maintenance.md)介绍按应用确认、声明式 `NotificationPolicy`（飞书与多路 Webhook）、巡检与修复。
- [平台可观测性](observability.md)介绍如何单向导出控制器自身的 OTLP 遥测。
- [高可用与恢复](resilience.md)涵盖主备切换、证书轮换、`management-v3` 冷备份和恢复。
- [架构说明](architecture.md)阐述 Go 控制面、11 类 CRD、持久化状态、派发、权限复核和执行器边界。
- [版本验收](verification.md)列出可复现的测试、安全与不变量属性测试及其适用范围。

[1.1.3 发行包](https://github.com/SamuelSupe/AgentCD/releases/tag/v1.1.3)提供 Linux AMD64 和 ARM64 两种架构。全新安装或从 1.1.2、1.1.1、1.1.0 或 1.0.0 升级请参阅[安装与运维](operations.md)。

# AgentCD documentation

AgentCD gives external AI agents a controlled way to deploy stateless Kubernetes applications. An agent uses MCP, the CLI or HTTP. It can discover an application, plan a change and recover a release across sessions. Start with the [interactive demo](https://samuelsupe.github.io/AgentCD/#demo) or the [first-release walkthrough](quickstart.md).

## Connect an agent

1. Use the [Linux installation guide](operations.md) for a fresh cluster installation, or start a [disposable demo](quickstart.md).
2. Give the agent its own scoped identity and [MCP skill](../skills/agentcd-mcp/SKILL.md) or [CLI skill](../skills/agentcd-cli/SKILL.md). The [development API reference](api.md) covers 15 default tools, 27 role extensions (42 tools total), 41 HTTP operations and recovery after a lost response.
3. Connect the agent to your observability platform separately. Decide which signals, minimum sample volume, thresholds and recovery actions apply. Keep raw data and credentials on that side of the boundary.

## Deliver and recover

| Goal | Guide |
| --- | --- |
| Register a CI artifact, poll OCI tags or adopt single/multi-port & `LoadBalancer` baselines | [Artifacts and adoption](onboarding.md) |
| Record a verified emergency update without restarting Pods | [Rebaseline an adopted application](onboarding.md#rebaseline-an-adopted-application) |
| Check the same artifact version in a loader and the main container | [Share a pin with an init container](onboarding.md#share-a-pin-with-an-init-container) |
| Confirm a reviewed startup probe or read-only Secret mount with separate approval | [Reconcile an adopted template (unreleased)](api.md#reconcile-an-adopted-template) |
| Discover targets, configure lifecycle hooks, promote versions and undo a stable release | [Application lifecycle](applications.md) |
| Judge a canary or blue-green gate and record the evidence | [Progressive delivery](progressive-delivery.md) |
| Take over, run a registered Job, resolve its effects and hand back | [Operations and control](workflows.md) |
| Resume from an inbox, coordinate reviewers or transfer work | [Agent coordination](autonomy.md) |

## Operate the platform

- [Retention, events and drift](maintenance.md) covers per-target cursors, declarative `NotificationPolicy` (Feishu & multi-destination webhooks), patrol and repair.
- [Platform observability](observability.md) configures one-way OTLP export for the controller itself.
- [High availability and recovery](resilience.md) covers failover, certificate changes, `management-v3` cold backups and restoration.
- [Architecture](architecture.md) explains the Go control plane, 11 CRDs, durable state, dispatch, permission checks and executor boundaries.
- [Release verification](verification.md) lists reproducible checks, property-based security/invariant tests and their limits.

Download the [1.1.3 release assets](https://github.com/SamuelSupe/AgentCD/releases/tag/v1.1.3) for Linux AMD64 or ARM64. See [installation and upgrades](operations.md) for fresh installs and upgrades from 1.1.2, 1.1.1, 1.1.0 or 1.0.0.

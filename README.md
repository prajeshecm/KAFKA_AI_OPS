## Architecture

### Current design: parallel subagents (B8)

An alert starts a **deterministic** LangGraph: code fans out to two specialist subagents in parallel,
a code router (triage) checks their reports, and an LLM supervisor runs **only** when evidence is weak
(a report not ok, low confidence, or missing). Diagram generated from code: `docs/diagrams/graph_subagents.mmd`.

```mermaid
---
config:
  flowchart:
    curve: linear
---
graph TD;
        __start__([<p>__start__</p>]):::first
        kafka_check(kafka_check)
        prometheus_check(prometheus_check)
        triage(triage)
        supervisor(supervisor)
        diagnose(diagnose)
        __end__([<p>__end__</p>]):::last
        __start__ --> kafka_check;
        __start__ --> prometheus_check;
        kafka_check --> triage;
        prometheus_check --> triage;
        supervisor --> diagnose;
        triage -.-> diagnose;
        triage -.-> supervisor;
        diagnose --> __end__;
        classDef default fill:#f2f0ff,line-height:1.2
        classDef first fill-opacity:0
        classDef last fill:#bfb6fc
```

| Node | Decided by | What it does |
|---|---|---|
| `kafka_check` | Code (fan-out) | Kafka subagent: live group state and lag; loads the `consumer-lag-triage` skill on demand |
| `prometheus_check` | Code (fan-out) | Prometheus subagent: exporter health, lag trend, produce vs consume rate |
| `triage` | Code (router) | Joins both reports; routes on status, confidence and missing reports |
| `supervisor` | LLM (only on escalation) | Asks specialists up to 2 sharp follow-ups through delegate tools |
| `diagnose` | LLM | Combines reports: live Kafka wins for current state, Prometheus wins for trends |

Solid arrows are fixed edges; dashed arrows are the router's choices.

### Previous design: single agent (B5–B7)

One agent planned, then looped over every tool itself. Diagram: `docs/diagrams/graph_single_agent.mmd`.

```mermaid
---
config:
  flowchart:
    curve: linear
---
graph TD;
	__start__(<p>__start__</p>)
	plan(plan)
	investigate(investigate)
	tools(tools)
	track(track)
	diagnose(diagnose)
	__end__(<p>__end__</p>)
	__start__ --> plan;
	plan --> investigate;
	investigate --> __end__;
	classDef default fill:#f2f0ff,line-height:1.2
	classDef first fill-opacity:0
	classDef last fill:#bfb6fc

```

**Why it changed:** the single agent let the model pick every step, and all raw tool output went into one
shared history. The parallel design moves orchestration into code, so it is **cheaper** (fewer model calls),
**faster** (Kafka and Prometheus run at the same time), **easier to test** (the router is pure code with
unit tests), and it keeps model freedom only where it adds value.

![Incident graph](docs/diagrams/graph_subagents.png)

# Kafka AI Ops Copilot

An AI operations copilot for Apache Kafka. It watches a real Kafka cluster, notices problems, and (in later milestones) investigates and fixes them safely with a human approving every change.

![CI](https://github.com/prajeshecm/KAFKA_AI_OPS/actions/workflows/ci.yml/badge.svg)

## Status: MVP 0 complete — "it notices"

MVP 0 is the foundation the agents will run on: a local Kafka platform with real apps, real metrics, real alerts, and three reproducible faults.

## What's in the stack

| Part | What it does | Port |
| --- | --- | --- |
| Kafka 4.0 (KRaft, no ZooKeeper) | Message broker | 9092 |
| Producer (Spring Boot, Java 21) | POST /orders?count=N sends orders | 8081 |
| Consumer (Spring Boot, Java 21) | Group orders-consumer, runs in Docker with a 512 MB limit | 8082 |
| kafka-exporter | Exposes consumer lag and topic metrics | 9308 |
| Prometheus | Scrapes metrics, evaluates the ConsumerLagHigh rule | 9090 |
| Alertmanager | Groups and routes alerts to a webhook | 9093 |
| Grafana | Dashboards stored as code | 3000 |

## Quick start

Prerequisites: Docker Desktop, Java 21, Git.

    git clone https://github.com/prajeshecm/KAFKA_AI_OPS.git
    cd KAFKA_AI_OPS
    docker compose up -d        # start Kafka, apps and observability
    curl -X POST "localhost:8081/orders?count=500"   # send some traffic

Open Grafana at localhost:3000 and watch consumer lag.

## Demo: break it on purpose

Each fault lives in faults/<name>/ with inject.sh, reset.sh and EXPECTED.md.

| Fault | What you see | Signal |
| --- | --- | --- |
| Rebalance loop | Consumer keeps leaving and rejoining the group | Lag climbs, rebalance logs |
| Too few partitions | One partition caps throughput, extra consumers sit idle | Lag on orders-1p |
| Memory limit | Container crash loop | Exit 137, OOMKilled=true |

    ./faults/memory-limit/inject.sh   # break it
    # watch: ConsumerLagHigh fires in Prometheus, then reaches Alertmanager
    ./faults/memory-limit/reset.sh    # restore

## Engineering practices

- Pre-commit with 14 hooks: YAML and JSON checks, hadolint, shellcheck, promtool, amtool, gitleaks for secrets, google-java-format.
- GitHub Actions CI: pre-commit lint plus Maven verify for each app (matrix), least-privilege permissions, concurrency cancel.
- Branch protection on main: pull requests only, three required checks, no force pushes.
- Dependabot keeps Actions, Docker images and Maven dependencies current.

## Roadmap

| MVP | Goal |
| --- | --- |
| 0 | Notices: platform, metrics, alerts, faults (done) |
| 1 | Investigates read-only: one agent, MCP tools, consumer lag |
| 2 | Remembers and cites: hybrid RAG over runbooks and past incidents |
| 3 | Fixes safely: code checks, critic, human approval bound to the diff |
| 4 | Chat: Slack ChatOps |
| 5 | Trustworthy: policy engine, kill switch, shadow mode |
| 6 | Upgrades: rolling Kafka upgrade across three brokers |
| 7 | Voice: Twilio calls |
| 8 | Application agent and an AWS EC2 demo with Terraform |

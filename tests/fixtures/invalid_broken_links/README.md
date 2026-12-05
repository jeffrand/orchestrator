# Dev AI System Technical Plan (Broken Links Fixture)

A four-plane engineering architecture combining **Google Antigravity**, **`agent-swarm` (Redis Streams)**, **isolated containers/micro-VMs + `git worktree`**, **Spec-Driven Development + TDD**, **stacked PRs + merge queues**, and **Discord Gateway v10**.

## Architecture Overview

1. [Missing Guide](docs/nonexistent-guide.md) (`R1-F1..R1-F8`)
2. [Bad Anchor](docs/01-workflows-and-swarm.md#anchor-does-not-exist) (`R1-F1..R1-F8`)
3. [Container Isolation, TDD & Visual Capture](docs/02-containers-and-tdd.md#r1-isolation-tdd--visual-verification) (`R1-F9..R1-F12`)
4. [Antigravity Harness & Multi-Model Orchestration](docs/03-antigravity-multimodel.md#r2-antigravity-harness--multi-model-orchestration) (`R2-F1..R2-F14`)
5. [Discord Control Plane & Screenshot Delivery](docs/04-discord-control-plane.md#r3-discord-communication-plane) (`R3-F1..R3-F14`)
6. [Research Bibliography](docs/05-research-bibliography.md#research-bibliography) (`R4-F21`)
7. [Rubric Self-Check Matrix](docs/rubric-self-check.md#rubric-self-check-matrix) (`R4-F21`)
8. [Master Technical Plan & Cross-Plane Contracts](TECHNICAL_PLAN.md#master-technical-plan) (`IC-1..IC-5`)

## E2E Validation Quickstart

```bash
bash tests/run_e2e.sh --self-test
bash tests/run_e2e.sh --tier 1
```

Validation checks `validate_diagrams.mjs` and `check_completeness_and_citations.py` across all deliverable files.

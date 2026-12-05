# Dev AI System Technical Plan (Baseline Reference Fixture)

A four-plane engineering architecture combining **Google Antigravity**, **`agent-swarm` (Redis Streams)**, **isolated containers/micro-VMs + `git worktree`**, **Spec-Driven Development + TDD + mutation/visual verification**, **stacked PRs + merge queues**, and **Discord Gateway v10** bidirectional direction and screenshot delivery.

## Architecture Overview

1. [Development Workflows, SDD, Swarm & Stacked PRs](docs/01-workflows-and-swarm.md#r1-workflows--execution-architecture) (`R1-F1..R1-F8`)
2. [Container Isolation, TDD & Visual Capture](docs/02-containers-and-tdd.md#r1-isolation-tdd--visual-verification) (`R1-F9..R1-F12`)
3. [Antigravity Harness & Multi-Model Orchestration](docs/03-antigravity-multimodel.md#r2-antigravity-harness--multi-model-orchestration) (`R2-F1..R2-F14`)
4. [Discord Control Plane & Screenshot Delivery](docs/04-discord-control-plane.md#r3-discord-communication-plane) (`R3-F1..R3-F14`)
5. [Research Bibliography](docs/05-research-bibliography.md#research-bibliography) (`R4-F21`)
6. [Rubric Self-Check Matrix](docs/rubric-self-check.md#rubric-self-check-matrix) (`R4-F21`)
7. [Master Technical Plan & Cross-Plane Contracts](TECHNICAL_PLAN.md#master-technical-plan) (`IC-1..IC-5`)

## E2E Validation Quickstart

Run real Mermaid v12 syntax validation (`validate_diagrams.mjs`) and Tier 1–4 completeness, boundary, contract, and citation verification (`check_completeness_and_citations.py`) via the canonical runner:

```bash
bash tests/run_e2e.sh --self-test
bash tests/run_e2e.sh --tier 1
bash tests/run_e2e.sh --tier 2
bash tests/run_e2e.sh --tier 3
bash tests/run_e2e.sh --tier 4
```

All validation runs confirm zero parse errors, zero placeholder tokens, working internal links, and 100% traceability to cited sources.

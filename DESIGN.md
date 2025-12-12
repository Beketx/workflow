Design: Event‑Driven Workflow Orchestration Engine

Overview
This document captures the key design decisions behind the in‑memory, event‑driven workflow engine implemented in this repository. The design focuses on:
- Readiness detection for node dispatch
- Fan‑out/fan‑in orchestration with race‑safe triggering
- Data passing and template resolution
- Idempotent worker execution
- Simplicity for a single‑process demo, with clear paths to production hardening

Code map (key modules)
- src/workflow_app/domain/models.py — Typed domain models (Node, DAG, Execution, NodeState)
- src/workflow_app/infrastructure/storage.py — InMemoryStorage with atomic updates and locks
- src/workflow_app/infrastructure/broker.py — InMemoryBroker (task and completion queues)
- src/workflow_app/orchestrator/orchestrator.py — Orchestrator core + DAGBuilder
- src/workflow_app/worker/workers.py — WorkerManager and built‑in handlers
- src/workflow_app/utils.py — Template resolution for {{ node_id.key }}
- src/workflow_app/api/routes.py — Thin FastAPI routes calling use cases
- src/workflow_app/usecases/*.py — Framework‑agnostic application services

Execution model
1) Submit: The client posts a JSON DAG. Use case validates structure and cycles (DAGBuilder) and persists an Execution with all nodes PENDING.
2) Trigger: The client triggers the execution. The orchestrator resolves all initially ready nodes (no deps) and publishes them to the broker.
3) Workers: Workers consume tasks, execute handlers, and publish completion events.
4) Orchestrator loop: Consumes completion events, updates state, and determines new ready nodes to dispatch. Completes the execution when terminal conditions are met.

State model
- Execution status: pending → running → completed/failed
- Node state (per node_id): PENDING | RUNNING | COMPLETED | FAILED
- Node outputs: JSON blobs stored by node_id upon completion

Readiness detection (dispatch eligibility)
Goal: Only dispatch a node when all its dependencies are COMPLETED.

Data structures
- adjacency: parents -> children (derived by DAGBuilder)
- reverse_deps: child -> set(parents)
- node_states: {node_id: NodeState}

Algorithm
- On trigger or on any completion event:
  - For each node N whose parents are all COMPLETED (reverse_deps[N] ⊆ COMPLETED):
    - If N not already dispatched (tracked set) and node_states[N] is PENDING:
      - Mark RUNNING and publish a task to the broker

Correctness properties
- No node will run before all parents complete
- Nodes with disjoint dependencies can run in parallel
- A node is dispatched at most once (dedicated dispatched set, plus state guards under a lock)

Fan‑out/fan‑in handling
- Fan‑out: When a node A completes, the orchestrator checks all of A’s children. Any child whose parents are all COMPLETED is dispatched immediately. Multiple children can be dispatched simultaneously (parallelism).
- Fan‑in: A child D that depends on B and C will not dispatch until both B and C are COMPLETED. The orchestrator checks this condition on every relevant completion event.

Race‑safety (millisecond concurrency)
- Problem: If B and C complete nearly simultaneously, D must dispatch exactly once.
- Solution: The orchestrator processes completion events under an asyncio lock and uses two guards:
  1) Node state check (PENDING → RUNNING is atomic)
  2) dispatched_nodes set to prevent duplicate publishes
- Even if readiness is evaluated twice due to concurrent events, only the first path can transition D from PENDING to RUNNING.

Data passing and template resolution
- Each node handler can emit a JSON output.
- Downstream node configs may contain placeholders like {{ node_id.key }}.
- Before dispatching a task, the orchestrator resolves templates by looking up prior node outputs and substituting the referenced values.
- Scope: Current resolver supports simple dotted keys (one level); it can be extended for nested paths or expressions.

Workers and idempotency
- Workers are consumer loops reading tasks from the broker.
- Handlers implemented:
  - input: returns seed/config
  - call_external_service: simulated HTTP call via sleep + dummy JSON
  - llm: mock inference returning a deterministic string
  - output: aggregates upstream results
- Idempotency: Workers track processed task IDs locally; if a duplicate task message arrives, the worker acknowledges without re‑executing side effects. In a real distributed setting, this would be augmented using a durable de‑duplication key (e.g., Redis SET with TTL or exactly‑once sinks).

Failure handling (current)
- If a handler raises, the node is marked FAILED and the execution can be marked FAILED.
- Retries/backoff are not implemented in this demo but are natural extensions (see Trade‑offs).

Message broker (demo vs production)
- Demo: InMemoryBroker uses asyncio queues for tasks and completions — simple and fast within a single process.
- Production: Replace with Kafka or Redis Streams. Key design points:
  - At‑least‑once delivery semantics are acceptable with idempotent workers and orchestrator.
  - Use consumer groups for workers to scale horizontally.
  - Use durable topics/streams to survive restarts.

Storage (demo vs production)
- Demo: InMemoryStorage maintains execution, node states, results, and tracking sets with an asyncio lock for atomic updates.
- Production: Replace with Redis or Postgres. Requirements:
  - Atomic state transitions (e.g., Lua scripts or SQL transactions)
  - Durable result storage
  - Efficient lookup for reverse dependencies and readiness checks

Concurrency model
- A single orchestrator task processes completion events sequentially under a lock, simplifying race handling.
- Parallelism comes from dispatching many ready nodes and having N worker consumers.
- This scales to multiple processes/services by ensuring a single orchestrator leader (e.g., leader election) or by sharding execution IDs.

Trade‑offs and alternatives
- In‑memory simplicity vs durability: The demo favors minimal dependencies and speed. The trade‑off is lack of persistence and multi‑process coordination. In production, use Redis/Kafka and persistent DB.
- At‑least‑once vs exactly‑once: We target at‑least‑once delivery with idempotent workers and state guards. Exactly‑once is complex and generally unnecessary for orchestration; prefer idempotency.
- Single orchestrator loop vs distributed coordination: A single consumer simplifies correctness. For HA, use a single leader with failover (e.g., Redis‑backed lock) or shard by execution.
- Template resolution scope: Simple {{ node.key }} keeps the resolver safe and predictable. Full expression languages bring power but increase complexity and security surface.
- Result model: The output node aggregates results for convenience; returning the entire node output map is kept as a fallback.

Testing strategy
- Unit tests could target DAGBuilder (cycle detection) and template resolution.
- Current effective tests prioritize end‑to‑end behavior: submit → trigger → wait → results, plus a health check.
- For production, add tests for race conditions (simulated concurrent completions), failure paths, and idempotency checks.

Extensibility
- New handlers: register new task types in WorkerManager
- Retries: Add exponential backoff and retry counts in node/exec state and re‑publish tasks on failure
- Timeouts: Enforce max runtime per node; mark as FAILED on timeout
- Metrics/Tracing: Emit structured events for observability (dispatch, start, success, failure)

Summary
The engine uses a minimal, race‑safe readiness algorithm, a fan‑in/fan‑out aware orchestrator, and idempotent workers over an in‑memory broker and storage. This provides a clean baseline for local development while mapping cleanly to production components (Redis/Kafka/Postgres) without changing the core orchestration logic.

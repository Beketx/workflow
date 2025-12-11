Workflow Orchestration Engine (In-Memory, Event-Driven)

Run and develop with uv (fast Python package manager).

Prerequisites
- Python 3.10+
- uv (install once)
- Docker + Docker Compose (for containerized deployment)

Quick Start with Docker (Recommended)
Single command to start API, Orchestrator, and Workers:
   docker-compose up

The API will be available at http://localhost:8000

To stop:
   docker-compose down

Setup (Local Development)
1) Sync dependencies from pyproject.toml
   uv sync

2) Run the API (FastAPI + Uvicorn)
   uv run uvicorn workflow_app.main:app --reload --host 0.0.0.0 --port 8000

3) Exercise endpoints
- Submit:      POST /workflows
- Trigger:     POST /workflows/trigger/{execution_id}
- Status:      GET  /workflows/{execution_id}
- Results:     GET  /workflows/{execution_id}/results

You can also use the included test_main.http for manual checks.

Testing
We include a small yet effective test suite:
- Health check (root endpoint)
- End-to-end fan-out/fan-in workflow that submits, triggers, waits for completion, and fetches results.

Run tests locally via uv:
   uv run pytest

Run tests in Docker:
   docker-compose run --rm workflow-api uv run pytest

Notes
- This demo uses in-memory broker, storage, and co-located workers. Replace with Redis/Kafka/Postgres and separate services for production.
- The workers mock external calls and LLM behavior with brief sleeps to simulate latency and ensure the orchestrator’s parallelism and fan-in are exercised.

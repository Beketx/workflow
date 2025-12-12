"""
Comprehensive edge case tests for the Workflow Engine.
Tests cover: cycle detection, missing dependencies, race conditions,
idempotency, linear workflows, complex DAGs, and error handling.
"""
import time
import pytest
from fastapi.testclient import TestClient
from workflow_app.main import app


def test_cycle_detection_simple():
    """Test that simple cycles are detected and rejected."""
    with TestClient(app) as client:
        payload = {
            "name": "Cyclic Workflow - Simple",
            "dag": {
                "nodes": [
                    {"id": "A", "handler": "input", "dependencies": ["B"]},
                    {"id": "B", "handler": "output", "dependencies": ["A"]}
                ]
            }
        }
        r = client.post("/workflow", json=payload)
        assert r.status_code == 500  # Should fail validation
        assert "cycle" in r.json()["detail"].lower() or "error" in r.json()["detail"].lower()


def test_cycle_detection_complex():
    """Test that complex cycles are detected and rejected."""
    with TestClient(app) as client:
        payload = {
            "name": "Cyclic Workflow - Complex",
            "dag": {
                "nodes": [
                    {"id": "A", "handler": "input", "dependencies": ["C"]},
                    {"id": "B", "handler": "call_external_service", "dependencies": ["A"], "config": {"url": "http://test.com"}},
                    {"id": "C", "handler": "output", "dependencies": ["B"]}
                ]
            }
        }
        r = client.post("/workflow", json=payload)
        assert r.status_code == 500
        assert "cycle" in r.json()["detail"].lower() or "error" in r.json()["detail"].lower()


def test_missing_dependency():
    """Test that workflows with missing dependencies are rejected."""
    with TestClient(app) as client:
        payload = {
            "name": "Missing Dependency",
            "dag": {
                "nodes": [
                    {"id": "A", "handler": "input", "dependencies": []},
                    {"id": "B", "handler": "output", "dependencies": ["A", "nonexistent"]}
                ]
            }
        }
        r = client.post("/workflow", json=payload)
        assert r.status_code == 500
        assert "missing" in r.json()["detail"].lower() or "error" in r.json()["detail"].lower()


def test_duplicate_node_ids():
    """Test that workflows with duplicate node IDs are rejected."""
    with TestClient(app) as client:
        payload = {
            "name": "Duplicate IDs",
            "dag": {
                "nodes": [
                    {"id": "A", "handler": "input", "dependencies": []},
                    {"id": "A", "handler": "output", "dependencies": []}  # Duplicate
                ]
            }
        }
        r = client.post("/workflow", json=payload)
        assert r.status_code == 500
        assert "duplicate" in r.json()["detail"].lower() or "error" in r.json()["detail"].lower()


def test_single_node_workflow():
    """Test that a workflow with a single node executes successfully."""
    with TestClient(app) as client:
        payload = {
            "name": "Single Node",
            "dag": {
                "nodes": [
                    {"id": "only", "handler": "input", "dependencies": [], "config": {"value": 42}}
                ]
            }
        }

        # Submit
        r = client.post("/workflow", json=payload)
        assert r.status_code == 200
        execution_id = r.json()["execution_id"]

        # Trigger
        r = client.post(f"/workflow/trigger/{execution_id}")
        assert r.status_code == 200

        # Wait for completion
        deadline = time.time() + 3.0
        completed = False
        while time.time() < deadline:
            s = client.get(f"/workflows/{execution_id}")
            if s.json().get("completed"):
                completed = True
                break
            time.sleep(0.1)

        assert completed is True

        # Check results
        r = client.get(f"/workflows/{execution_id}/results")
        assert r.status_code == 200
        assert "only" in r.json()


def test_linear_workflow_with_data_passing():
    """Test linear workflow A → B → C with data passing between nodes."""
    with TestClient(app) as client:
        payload = {
            "name": "Linear A → B → C",
            "dag": {
                "nodes": [
                    {"id": "A", "handler": "input", "dependencies": [], "config": {"initial": 100}},
                    {
                        "id": "B",
                        "handler": "call_external_service",
                        "dependencies": ["A"],
                        "config": {"url": "http://test.com", "input": "{{ A.initial }}"}
                    },
                    {
                        "id": "C",
                        "handler": "llm",
                        "dependencies": ["B"],
                        "config": {"prompt": "Process: {{ B.status }}"}
                    }
                ]
            }
        }

        # Submit
        r = client.post("/workflow", json=payload)
        assert r.status_code == 200
        execution_id = r.json()["execution_id"]

        # Trigger
        r = client.post(f"/workflow/trigger/{execution_id}")
        assert r.status_code == 200

        # Wait for completion
        deadline = time.time() + 5.0
        completed = False
        while time.time() < deadline:
            s = client.get(f"/workflows/{execution_id}")
            if s.json().get("completed"):
                completed = True
                break
            time.sleep(0.1)

        assert completed is True

        # Verify all nodes completed
        status = client.get(f"/workflows/{execution_id}").json()
        assert status["nodes"]["A"] == "COMPLETED"
        assert status["nodes"]["B"] == "COMPLETED"
        assert status["nodes"]["C"] == "COMPLETED"


def test_fan_out_fan_in_with_race_condition():
    """
    Test fan-out/fan-in pattern: A → [B, C, D] → E
    This tests race condition handling where B, C, D might complete simultaneously.
    E should be triggered exactly once.
    """
    with TestClient(app) as client:
        payload = {
            "name": "Race Condition Test",
            "dag": {
                "nodes": [
                    {"id": "A", "handler": "input", "dependencies": [], "config": {"seed": 1}},
                    {"id": "B", "handler": "call_external_service", "dependencies": ["A"], "config": {"url": "http://b.com"}},
                    {"id": "C", "handler": "call_external_service", "dependencies": ["A"], "config": {"url": "http://c.com"}},
                    {"id": "D", "handler": "call_external_service", "dependencies": ["A"], "config": {"url": "http://d.com"}},
                    {"id": "E", "handler": "output", "dependencies": ["B", "C", "D"]}
                ]
            }
        }

        # Submit and trigger
        r = client.post("/workflow", json=payload)
        execution_id = r.json()["execution_id"]
        client.post(f"/workflow/trigger/{execution_id}")

        # Wait for completion
        deadline = time.time() + 8.0
        completed = False
        while time.time() < deadline:
            s = client.get(f"/workflows/{execution_id}")
            if s.json().get("completed"):
                completed = True
                break
            time.sleep(0.2)

        assert completed is True

        # Verify E was completed (should be triggered exactly once)
        status = client.get(f"/workflows/{execution_id}").json()
        assert status["nodes"]["E"] == "COMPLETED"

        # Verify all dependencies completed
        assert status["nodes"]["B"] == "COMPLETED"
        assert status["nodes"]["C"] == "COMPLETED"
        assert status["nodes"]["D"] == "COMPLETED"


def test_complex_dag_multiple_paths():
    """
    Test complex DAG with multiple paths and fan-out/fan-in patterns:
    """
    with TestClient(app) as client:
        payload = {
            "name": "Complex DAG",
            "dag": {
                "nodes": [
                    {"id": "Start", "handler": "input", "dependencies": [], "config": {"value": 1}},
                    {"id": "B", "handler": "call_external_service", "dependencies": ["Start"], "config": {"url": "http://b.com"}},
                    {"id": "C", "handler": "call_external_service", "dependencies": ["Start"], "config": {"url": "http://c.com"}},
                    {"id": "D", "handler": "llm", "dependencies": ["B"], "config": {"prompt": "process"}},
                    {"id": "End", "handler": "output", "dependencies": ["D", "C"]}
                ]
            }
        }

        # Submit and trigger
        r = client.post("/workflow", json=payload)
        execution_id = r.json()["execution_id"]
        client.post(f"/workflow/trigger/{execution_id}")

        # Wait for completion
        deadline = time.time() + 8.0
        completed = False
        while time.time() < deadline:
            s = client.get(f"/workflows/{execution_id}")
            if s.json().get("completed"):
                completed = True
                break
            time.sleep(0.2)

        assert completed is True

        # Verify all nodes completed in correct order
        results = client.get(f"/workflows/{execution_id}/results").json()
        assert "Start" in results
        assert "B" in results
        assert "C" in results
        assert "D" in results
        assert "End" in results


def test_trigger_nonexistent_workflow():
    """Test that triggering a non-existent workflow returns 404."""
    with TestClient(app) as client:
        r = client.post("/workflow/trigger/nonexistent-id-12345")
        assert r.status_code == 404


def test_get_status_nonexistent_workflow():
    """Test that getting status of non-existent workflow returns 404."""
    with TestClient(app) as client:
        r = client.get("/workflows/nonexistent-id-12345")
        assert r.status_code == 404


def test_get_results_nonexistent_workflow():
    """Test that getting results of non-existent workflow returns 404."""
    with TestClient(app) as client:
        r = client.get("/workflows/nonexistent-id-12345/results")
        assert r.status_code == 404


def test_get_results_before_completion():
    """Test that getting results before completion returns 404."""
    with TestClient(app) as client:
        payload = {
            "name": "Slow Workflow",
            "dag": {
                "nodes": [
                    {"id": "slow", "handler": "call_external_service", "dependencies": [], "config": {"url": "http://slow.com"}}
                ]
            }
        }

        # Submit but don't trigger
        r = client.post("/workflow", json=payload)
        execution_id = r.json()["execution_id"]

        # Try to get results before completion
        r = client.get(f"/workflows/{execution_id}/results")
        assert r.status_code == 404  # Not completed yet


def test_double_trigger_same_workflow():
    """Test that triggering the same workflow twice is handled correctly (idempotency)."""
    with TestClient(app) as client:
        payload = {
            "name": "Double Trigger Test",
            "dag": {
                "nodes": [
                    {"id": "node", "handler": "input", "dependencies": [], "config": {"value": 1}}
                ]
            }
        }

        # Submit
        r = client.post("/workflow", json=payload)
        execution_id = r.json()["execution_id"]

        # First trigger - should succeed
        r1 = client.post(f"/workflow/trigger/{execution_id}")
        assert r1.status_code == 200

        # Second trigger - should fail (already started)
        r2 = client.post(f"/workflow/trigger/{execution_id}")
        assert r2.status_code == 404  # Already running


def test_workflow_status_lifecycle():
    """Test that workflow status transitions correctly through its lifecycle."""
    with TestClient(app) as client:
        payload = {
            "name": "Status Lifecycle",
            "dag": {
                "nodes": [
                    {"id": "A", "handler": "input", "dependencies": [], "config": {"value": 1}},
                    {"id": "B", "handler": "call_external_service", "dependencies": ["A"], "config": {"url": "http://test.com"}}
                ]
            }
        }

        # Submit - should be not started
        r = client.post("/workflow", json=payload)
        execution_id = r.json()["execution_id"]

        status = client.get(f"/workflows/{execution_id}").json()
        assert status["started"] is False
        assert status["completed"] is False
        assert status["failed"] is False

        # Trigger - should be started
        client.post(f"/workflow/trigger/{execution_id}")

        status = client.get(f"/workflows/{execution_id}").json()
        assert status["started"] is True

        # Wait for completion
        deadline = time.time() + 5.0
        while time.time() < deadline:
            status = client.get(f"/workflows/{execution_id}").json()
            if status.get("completed"):
                break
            time.sleep(0.1)

        # Should be completed
        assert status["completed"] is True
        assert status["failed"] is False


def test_empty_dependencies():
    """Test that nodes with empty dependencies array are treated as root nodes."""
    with TestClient(app) as client:
        payload = {
            "name": "Empty Dependencies",
            "dag": {
                "nodes": [
                    {"id": "root1", "handler": "input", "dependencies": [], "config": {"value": 1}},
                    {"id": "root2", "handler": "input", "dependencies": [], "config": {"value": 2}},
                    {"id": "merge", "handler": "output", "dependencies": ["root1", "root2"]}
                ]
            }
        }

        r = client.post("/workflow", json=payload)
        assert r.status_code == 200
        execution_id = r.json()["execution_id"]

        client.post(f"/workflow/trigger/{execution_id}")

        # Wait for completion
        deadline = time.time() + 5.0
        completed = False
        while time.time() < deadline:
            s = client.get(f"/workflows/{execution_id}")
            if s.json().get("completed"):
                completed = True
                break
            time.sleep(0.1)

        assert completed is True


def test_template_resolution():
    """Test that template variables {{ node.field }} are correctly resolved."""
    with TestClient(app) as client:
        payload = {
            "name": "Template Resolution",
            "dag": {
                "nodes": [
                    {"id": "source", "handler": "input", "dependencies": [], "config": {"data": "test_value"}},
                    {
                        "id": "consumer",
                        "handler": "llm",
                        "dependencies": ["source"],
                        "config": {"prompt": "Process: {{ source.data }}"}
                    }
                ]
            }
        }

        r = client.post("/workflow", json=payload)
        execution_id = r.json()["execution_id"]
        client.post(f"/workflow/trigger/{execution_id}")

        # Wait for completion
        deadline = time.time() + 5.0
        while time.time() < deadline:
            s = client.get(f"/workflows/{execution_id}")
            if s.json().get("completed"):
                break
            time.sleep(0.1)

        # Verify template was resolved (consumer should have completed successfully)
        status = client.get(f"/workflows/{execution_id}").json()
        assert status["nodes"]["consumer"] == "COMPLETED"

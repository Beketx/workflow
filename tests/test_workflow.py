import time
from fastapi.testclient import TestClient
from workflow_app.main import app


def test_root_health():
    with TestClient(app) as client:
        r = client.get("/")
        assert r.status_code == 200
        assert r.json().get("message") == "OK"


def test_submit_trigger_complete_simple_fanout_fanin():
    with TestClient(app) as client:
        # Submit a small fan-out/fan-in workflow
        payload = {
            "name": "Parallel API Fetcher",
            "dag": {
                "nodes": [
                    {"id": "input", "handler": "input", "dependencies": [], "config": {"seed": 1}},
                    {"id": "get_user", "handler": "call_external_service", "dependencies": ["input"], "config": {"url": "http://localhost:8911/document/policy/list"}},
                    {"id": "get_posts", "handler": "call_external_service", "dependencies": ["input"], "config": {"url": "http://localhost:8911/document/policy/list"}},
                    {"id": "get_comments", "handler": "call_external_service", "dependencies": ["input"], "config": {"url": "http://localhost:8911/document/policy/list"}},
                    {"id": "output", "handler": "output", "dependencies": ["get_user", "get_posts", "get_comments"]},
                ]
            }
        }
        r = client.post("/workflow", json=payload)
        assert r.status_code == 200
        execution_id = r.json()["execution_id"]
        assert execution_id

        # Trigger execution
        r = client.post(f"/workflow/trigger/{execution_id}")
        assert r.status_code == 200

        # Poll status until completed (fast, in-memory)
        deadline = time.time() + 8.0
        completed = False
        last_body = None
        while time.time() < deadline:
            s = client.get(f"/workflows/{execution_id}")
            assert s.status_code == 200
            body = s.json()
            last_body = body
            completed = body.get("completed", False)
            if completed:
                break
            time.sleep(0.2)

        if not completed:
            print(f"Workflow did not complete. Last status: {last_body}")
        assert completed is True

        # Fetch results
        r = client.get(f"/workflows/{execution_id}/results")
        assert r.status_code == 200
        data = r.json()
        assert isinstance(data, dict)
        # Output should aggregate results
        assert "output" in data or data != {}

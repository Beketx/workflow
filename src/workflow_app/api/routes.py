from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field
from typing import Any, Dict, List, Optional

from workflow_app.usecases.submit_workflow import SubmitWorkflowUseCase
from workflow_app.usecases.trigger_execution import TriggerExecutionUseCase
from workflow_app.usecases.get_status import GetWorkflowStatusUseCase
from workflow_app.usecases.get_results import GetWorkflowResultsUseCase

router = APIRouter()


class DAGNode(BaseModel):
    id: str
    handler: str
    dependencies: List[str] = Field(default_factory=list)
    config: Optional[Dict[str, Any]] = None


class DAGModel(BaseModel):
    nodes: List[DAGNode]


class WorkflowPayload(BaseModel):
    name: str
    dag: DAGModel


@router.post("/workflow")
async def submit_workflow(payload: WorkflowPayload):
    """Submit a new workflow JSON for execution. Returns execution_id."""
    try:
        execution_id = await SubmitWorkflowUseCase().execute(payload.model_dump())
        return {"execution_id": execution_id}
    except ValueError as e:
        # Validation error (cycle detection, missing dependencies, etc.)
        raise HTTPException(status_code=500, detail=str(e))
    except Exception as e:
        # Other unexpected errors
        raise HTTPException(status_code=500, detail=f"Internal server error: {str(e)}")


@router.post("/workflow/trigger/{execution_id}")
async def trigger_execution(execution_id: str):
    """Triggers the execution to start. Optional: submit node params."""
    ok = await TriggerExecutionUseCase().execute(execution_id)
    if not ok:
        raise HTTPException(status_code=404, detail="Execution not found or already running")
    return {"status": "started", "execution_id": execution_id}


@router.get("/workflows/{execution_id}")
async def get_workflow_status(execution_id: str):
    """Retrieve the current status of the workflow (Pending, Running, Completed)."""
    status = await GetWorkflowStatusUseCase().execute(execution_id)
    if status is None:
        raise HTTPException(status_code=404, detail="Execution not found")
    return status


@router.get("/workflows/{execution_id}/results")
async def get_workflow_results(execution_id: str):
    """Retrieve the final aggregated output of the workflow."""
    results = await GetWorkflowResultsUseCase().execute(execution_id)
    if results is None:
        raise HTTPException(status_code=404, detail="Execution not found or not completed")
    return results

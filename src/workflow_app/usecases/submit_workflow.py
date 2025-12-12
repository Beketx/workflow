import uuid
from typing import Dict, Any
from workflow_app.domain.models import Execution, NodeState
from workflow_app.orchestrator.orchestrator import DAGBuilder
from workflow_app.app_context import get_storage


class SubmitWorkflowUseCase:
    async def execute(self, payload: Dict[str, Any]) -> str:
        name = payload.get("name", f"wf-{uuid.uuid4()}")
        dag = DAGBuilder.build_and_validate(name, payload)
        # Create execution with all nodes pending
        execution_id = str(uuid.uuid4())
        ex = Execution(id=execution_id, name=name, dag=dag)
        # Initialize node states to PENDING
        for nid in dag.nodes:
            ex.node_state[nid] = NodeState.PENDING
        # Persist
        storage = get_storage()
        await storage.create_execution(ex)
        return execution_id

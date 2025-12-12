from typing import Optional, Dict, Any
from workflow_app.app_context import get_storage


class GetWorkflowStatusUseCase:
    async def execute(self, execution_id: str) -> Optional[Dict[str, Any]]:
        storage = get_storage()
        ex = await storage.get_execution(execution_id)
        if not ex:
            return None
        return {
            "id": ex.id,
            "name": ex.name,
            "started": ex.started,
            "completed": ex.completed,
            "failed": ex.failed,
            "error": ex.error,
            "nodes": {nid: state.value for nid, state in ex.node_state.items()},
        }

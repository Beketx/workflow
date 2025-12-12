from typing import Optional, Dict, Any
from workflow_app.app_context import get_storage


class GetWorkflowResultsUseCase:
    async def execute(self, execution_id: str) -> Optional[Dict[str, Any]]:
        storage = get_storage()
        ex = await storage.get_execution(execution_id)
        if not ex or not ex.completed:
            return None
        return ex.node_results

from typing import Optional
from workflow_app.app_context import get_storage, get_orchestrator


class TriggerExecutionUseCase:
    async def execute(self, execution_id: str) -> bool:
        storage = get_storage()
        # mark started atomically; false if already started or not exists
        ok = await storage.mark_started(execution_id)
        if not ok:
            return False
        # kickoff orchestrator
        orchestrator = get_orchestrator()
        await orchestrator.kickoff(execution_id)
        return True

import asyncio
from typing import Dict, Optional, Any, List
from workflow_app.domain.models import Execution, NodeState, DAG, Node


class InMemoryStorage:
    def __init__(self) -> None:
        self._executions: Dict[str, Execution] = {}
        self._lock = asyncio.Lock()

    async def create_execution(self, execution: Execution) -> None:
        async with self._lock:
            self._executions[execution.id] = execution

    async def get_execution(self, execution_id: str) -> Optional[Execution]:
        async with self._lock:
            return self._executions.get(execution_id)

    async def list_executions(self) -> List[Execution]:
        async with self._lock:
            return list(self._executions.values())

    async def mark_started(self, execution_id: str) -> bool:
        async with self._lock:
            ex = self._executions.get(execution_id)
            if not ex or ex.started:
                return False
            ex.started = True
            # initialize node states
            for nid in ex.dag.nodes:
                ex.node_state.setdefault(nid, NodeState.PENDING)
            return True

    async def update_node_state(self, execution_id: str, node_id: str, state: NodeState) -> None:
        async with self._lock:
            ex = self._executions[execution_id]
            ex.node_state[node_id] = state

    async def record_node_result(self, execution_id: str, node_id: str, result: Dict[str, Any]) -> None:
        async with self._lock:
            ex = self._executions[execution_id]
            ex.node_results[node_id] = result

    async def mark_completed_if_done(self, execution_id: str) -> None:
        async with self._lock:
            ex = self._executions[execution_id]
            if all(state in (NodeState.COMPLETED,)
                   for state in ex.node_state.values()):
                ex.completed = True

    async def set_failed(self, execution_id: str, error: str) -> None:
        async with self._lock:
            ex = self._executions[execution_id]
            ex.failed = True
            ex.error = error

    async def mark_dispatched(self, execution_id: str, node_id: str) -> bool:
        async with self._lock:
            ex = self._executions[execution_id]
            if node_id in ex.dispatched_nodes:
                return False
            ex.dispatched_nodes.add(node_id)
            return True

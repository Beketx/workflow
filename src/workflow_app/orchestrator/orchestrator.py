import asyncio
from typing import Dict, List, Any, Optional
from workflow_app.domain.models import DAG, Node, Execution, NodeState
from workflow_app.infrastructure.storage import InMemoryStorage
from workflow_app.infrastructure.broker import InMemoryBroker, TaskMessage, CompletionEvent
from workflow_app.utils import resolve_templates


class Orchestrator:
    def __init__(self, storage: InMemoryStorage, broker: InMemoryBroker) -> None:
        self.storage = storage
        self.broker = broker
        self._event_task: Optional[asyncio.Task] = None
        self._lock = asyncio.Lock()

    async def start(self) -> None:
        if self._event_task is None:
            self._event_task = asyncio.create_task(self._event_loop())

    async def _event_loop(self) -> None:
        while True:
            event = await self.broker.consume_event()
            await self._handle_completion(event)

    async def _handle_completion(self, event: CompletionEvent) -> None:
        ex = await self.storage.get_execution(event.execution_id)
        if ex is None or ex.completed or ex.failed:
            return
        # Idempotent: if node already completed, ignore
        if ex.node_state.get(event.node_id) == NodeState.COMPLETED:
            return
        if event.success:
            await self.storage.update_node_state(ex.id, event.node_id, NodeState.COMPLETED)
            await self.storage.record_node_result(ex.id, event.node_id, event.result)
        else:
            await self.storage.update_node_state(ex.id, event.node_id, NodeState.FAILED)
            await self.storage.set_failed(ex.id, event.error or "Unknown error")
            return
        # Check overall completion
        await self.storage.mark_completed_if_done(ex.id)
        ex2 = await self.storage.get_execution(ex.id)
        if ex2 and not ex2.completed and not ex2.failed:
            await self._dispatch_ready_nodes(ex2)

    async def kickoff(self, execution_id: str) -> None:
        ex = await self.storage.get_execution(execution_id)
        if not ex:
            return
        await self._dispatch_ready_nodes(ex)

    async def _dispatch_ready_nodes(self, ex: Execution) -> None:
        async with self._lock:
            # Determine ready nodes: PENDING and all parents COMPLETED
            ready: List[str] = []
            for nid, state in ex.node_state.items():
                if state != NodeState.PENDING:
                    continue
                parents = ex.dag.parents_of(nid)
                if all(ex.node_state.get(p) == NodeState.COMPLETED for p in parents):
                    ready.append(nid)
            # Dispatch
            for nid in ready:
                if not await self.storage.mark_dispatched(ex.id, nid):
                    continue
                await self.storage.update_node_state(ex.id, nid, NodeState.RUNNING)
                node = ex.dag.nodes[nid]
                # Build payload: resolved config and parents results
                config = node.config or {}
                resolved_config = resolve_templates(config, ex.node_results)
                parents_results = {pid: ex.node_results.get(pid, {}) for pid in ex.dag.parents_of(nid)}
                payload = {
                    "execution_id": ex.id,
                    "node_id": nid,
                    "handler": node.handler,
                    "config": resolved_config,
                    "parents": parents_results,
                }
                await self.broker.publish_task(TaskMessage(execution_id=ex.id, node_id=nid, handler=node.handler, payload=payload))


# DAG utilities
class DAGBuilder:
    @staticmethod
    def build_and_validate(name: str, payload: Dict[str, Any]) -> DAG:
        dag_nodes = payload["dag"]["nodes"]
        nodes_by_id: Dict[str, Node] = {}
        for raw in dag_nodes:
            nid = raw["id"]
            if nid in nodes_by_id:
                raise ValueError(f"Duplicate node id: {nid}")
            node = Node(id=nid, handler=raw["handler"], dependencies=list(raw.get("dependencies", [])), config=raw.get("config") or None)
            nodes_by_id[nid] = node
        # Validate dependencies exist
        for node in nodes_by_id.values():
            for dep in node.dependencies:
                if dep not in nodes_by_id:
                    raise ValueError(f"Node {node.id} depends on missing node {dep}")
        # Build children adjacency
        children: Dict[str, List[str]] = {nid: [] for nid in nodes_by_id}
        for node in nodes_by_id.values():
            for dep in node.dependencies:
                children[dep].append(node.id)
        dag = DAG(nodes=nodes_by_id, children=children)
        # Cycle detection via DFS
        DAGBuilder._assert_acyclic(dag)
        return dag

    @staticmethod
    def _assert_acyclic(dag: DAG) -> None:
        WHITE, GRAY, BLACK = 0, 1, 2
        color: Dict[str, int] = {nid: WHITE for nid in dag.nodes}

        def dfs(u: str) -> None:
            color[u] = GRAY
            for v in dag.children_of(u):
                if color[v] == GRAY:
                    raise ValueError("Cycle detected")
                if color[v] == WHITE:
                    dfs(v)
            color[u] = BLACK

        for nid in dag.nodes:
            if color[nid] == WHITE:
                dfs(nid)

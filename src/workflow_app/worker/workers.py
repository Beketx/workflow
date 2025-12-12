import asyncio
from typing import Dict, Any, Optional, Set, Tuple
from workflow_app.infrastructure.broker import InMemoryBroker, TaskMessage, CompletionEvent


class WorkerManager:
    def __init__(self, broker: InMemoryBroker) -> None:
        self.broker = broker
        self._task: Optional[asyncio.Task] = None
        self._processed: Set[Tuple[str, str]] = set()

    async def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._loop())

    async def _loop(self) -> None:
        while True:
            msg = await self.broker.consume_task()
            key = (msg.execution_id, msg.node_id)
            if key in self._processed:
                # idempotency: emit same completion again but do not re-run logic
                await self.broker.publish_event(CompletionEvent(
                    execution_id=msg.execution_id,
                    node_id=msg.node_id,
                    success=True,
                    result={"idempotent": True}
                ))
                continue
            try:
                result = await self._handle(msg)
                self._processed.add(key)
                await self.broker.publish_event(CompletionEvent(
                    execution_id=msg.execution_id,
                    node_id=msg.node_id,
                    success=True,
                    result=result
                ))
            except Exception as e:
                await self.broker.publish_event(CompletionEvent(
                    execution_id=msg.execution_id,
                    node_id=msg.node_id,
                    success=False,
                    result={},
                    error=str(e)
                ))

    async def _handle(self, msg: TaskMessage) -> Dict[str, Any]:
        handler = msg.handler
        payload = msg.payload
        if handler == "input":
            # simply pass through config as output
            return {"ok": True, **(payload.get("config") or {})}
        if handler == "call_external_service":
            # mock external call
            url = (payload.get("config") or {}).get("url", "http://example.com")
            await asyncio.sleep(1.2)
            return {"status": 200, "url": url, "data": {"message": "dummy"}}
        if handler == "llm":
            prompt = (payload.get("config") or {}).get("prompt", "")
            await asyncio.sleep(0.5)
            return {"text": f"MOCK_LLM_RESPONSE: {prompt}"}
        if handler == "output":
            # aggregate parents
            parents: Dict[str, Dict[str, Any]] = payload.get("parents", {})
            return {"aggregated": parents}
        # default: echo
        return {"echo": payload}

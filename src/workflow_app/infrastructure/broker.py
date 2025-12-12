import asyncio
from dataclasses import dataclass
from typing import Any, Dict


@dataclass
class TaskMessage:
    execution_id: str
    node_id: str
    handler: str
    payload: Dict[str, Any]


@dataclass
class CompletionEvent:
    execution_id: str
    node_id: str
    success: bool
    result: Dict[str, Any]
    error: str | None = None


class InMemoryBroker:
    def __init__(self) -> None:
        self.tasks: asyncio.Queue[TaskMessage] = asyncio.Queue()
        self.events: asyncio.Queue[CompletionEvent] = asyncio.Queue()

    async def publish_task(self, task: TaskMessage) -> None:
        await self.tasks.put(task)

    async def publish_event(self, event: CompletionEvent) -> None:
        await self.events.put(event)

    async def consume_task(self) -> TaskMessage:
        return await self.tasks.get()

    async def consume_event(self) -> CompletionEvent:
        return await self.events.get()

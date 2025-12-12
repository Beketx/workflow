from typing import Optional
from workflow_app.infrastructure.storage import InMemoryStorage
from workflow_app.infrastructure.broker import InMemoryBroker
from workflow_app.orchestrator.orchestrator import Orchestrator
from workflow_app.worker.workers import WorkerManager


storage: Optional[InMemoryStorage] = None
broker: Optional[InMemoryBroker] = None
orchestrator: Optional[Orchestrator] = None
workers: Optional[WorkerManager] = None


def init_context() -> None:
    global storage, broker, orchestrator, workers
    # Always create fresh instances
    storage = InMemoryStorage()
    broker = InMemoryBroker()
    orchestrator = Orchestrator(storage=storage, broker=broker)
    workers = WorkerManager(broker=broker)


def get_storage() -> InMemoryStorage:
    assert storage is not None
    return storage


def get_broker() -> InMemoryBroker:
    assert broker is not None
    return broker


def get_orchestrator() -> Orchestrator:
    assert orchestrator is not None
    return orchestrator


def get_workers() -> WorkerManager:
    assert workers is not None
    return workers

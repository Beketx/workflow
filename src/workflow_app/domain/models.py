from __future__ import annotations
from dataclasses import dataclass, field
from enum import Enum
from typing import Dict, List, Any, Optional, Set


class NodeState(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


@dataclass
class Node:
    id: str
    handler: str
    dependencies: List[str]
    config: Optional[Dict[str, Any]] = None


@dataclass
class DAG:
    nodes: Dict[str, Node]
    children: Dict[str, List[str]] = field(default_factory=dict)

    def parents_of(self, node_id: str) -> List[str]:
        return self.nodes[node_id].dependencies

    def children_of(self, node_id: str) -> List[str]:
        return self.children.get(node_id, [])


@dataclass
class Execution:
    id: str
    name: str
    dag: DAG
    node_state: Dict[str, NodeState] = field(default_factory=dict)
    node_results: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    started: bool = False
    completed: bool = False
    failed: bool = False
    error: Optional[str] = None
    dispatched_nodes: Set[str] = field(default_factory=set)

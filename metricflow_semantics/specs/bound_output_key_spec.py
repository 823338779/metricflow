from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Optional

from metricflow_semantics.specs.instance_spec import InstanceSpec, InstanceSpecVisitor
from metricflow_semantics.toolkit.visitor import VisitorOutputT
from typing_extensions import override

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class BoundOutputKeySpec(InstanceSpec):
    """A public output slot whose identity is independent of every source path."""

    # Stable position in the request's complete output grouping list.
    position: int
    # Semantic kind of the aligned source values: categorical, time, or entity.
    kind: str
    # Explicit shared time granularity, or None for non-time keys.
    grain: Optional[str]

    def __post_init__(self) -> None:  # noqa: D105
        if self.kind not in ("categorical", "time", "entity"):
            raise ValueError(f"Unsupported bound output key kind: {self.kind}")

    @property
    @override
    def dunder_name(self) -> str:
        return self.element_name

    @override
    def accept(self, visitor: InstanceSpecVisitor[VisitorOutputT]) -> VisitorOutputT:
        return visitor.visit_bound_output_key_spec(self)

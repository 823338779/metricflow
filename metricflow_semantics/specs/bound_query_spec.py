from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING

from metricflow_semantics.specs.bound_output_key_spec import BoundOutputKeySpec
from metricflow_semantics.specs.instance_spec import LinkableInstanceSpec
from metricflow_semantics.specs.metric_spec import MetricSpec

from metricflow_semantic_interfaces.dataclass_serialization import SerializableDataclass

if TYPE_CHECKING:
    from metricflow_semantics.specs.query_spec import MetricFlowQuerySpec

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class BoundKeySource(SerializableDataclass):
    """Associate one public output slot with a branch's resolved source spec."""

    output_key: BoundOutputKeySpec
    source_spec: LinkableInstanceSpec


@dataclass(frozen=True)
class BoundMetricSpec(SerializableDataclass):
    """Validated native query context for one requested metric before alignment."""

    metric_spec: MetricSpec
    # Keep repeated source specs when they feed distinct public slots.
    key_sources: tuple[BoundKeySource, ...]
    source_query_spec: MetricFlowQuerySpec

    def __post_init__(self) -> None:  # noqa: D105
        if (
            self.source_query_spec.bound_query_spec is not None
            or self.source_query_spec.order_by_specs
            or self.source_query_spec.limit is not None
        ):
            raise ValueError("source_query_spec must have no nested bindings, final order, or limit")


@dataclass(frozen=True)
class BoundQuerySpec(SerializableDataclass):
    """Ordered public outputs and independent per-requested-metric source contexts."""

    output_keys: tuple[BoundOutputKeySpec, ...]
    metric_bindings: tuple[BoundMetricSpec, ...]

    def __post_init__(self) -> None:  # noqa: D105
        output_names = [key.element_name for key in self.output_keys]
        if len(output_names) != len(set(output_names)):
            raise ValueError("Bound output key names must be unique")

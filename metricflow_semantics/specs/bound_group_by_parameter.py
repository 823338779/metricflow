from __future__ import annotations

import logging
from dataclasses import dataclass

from metricflow_semantics.protocols.query_parameter import GroupByQueryParameter

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class MetricGroupByBinding:
    """Selects the source group-by parameter for a requested metric."""

    # Name of the top-level metric in the request.
    metric_name: str
    # Group-by parameter to resolve for this metric.
    parameter: GroupByQueryParameter


@dataclass(frozen=True)
class BoundGroupByParameter:
    """Defines a shared output key with a source group-by parameter per metric."""

    # Name of the output key shared by the bound metrics.
    name: str
    # Source group-by parameters for the requested metrics.
    bindings: tuple[MetricGroupByBinding, ...]


BoundGroupByInput = GroupByQueryParameter | BoundGroupByParameter

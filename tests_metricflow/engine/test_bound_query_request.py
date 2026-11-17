from __future__ import annotations

import logging

from metricflow_semantics.specs.bound_group_by_parameter import (
    BoundGroupByInput,
    BoundGroupByParameter,
    MetricGroupByBinding,
)
from metricflow_semantics.specs.query_param_implementations import DimensionOrEntityParameter, TimeDimensionParameter

from metricflow.engine.metricflow_engine import MetricFlowQueryRequest, MetricFlowRequestId

logger = logging.getLogger(__name__)


def test_request_preserves_bound_inputs_when_copied() -> None:
    """Preserve ordered group-by inputs when creating and copying a request."""
    shared_region = DimensionOrEntityParameter(name="store__region")
    bound_country = BoundGroupByParameter(
        name="country",
        bindings=(
            MetricGroupByBinding("sales_amount", DimensionOrEntityParameter(name="buyer__country")),
            MetricGroupByBinding("refund_amount", DimensionOrEntityParameter(name="seller__country")),
        ),
    )
    shared_month = TimeDimensionParameter(name="metric_time", grain="month")
    bound_inputs: list[BoundGroupByInput] = [shared_region, bound_country, shared_month]
    request = MetricFlowQueryRequest.create(metric_names=["sales_amount", "refund_amount"], bound_group_by=bound_inputs)
    new_request_id = MetricFlowRequestId(mf_rid="copied")
    copied = request.with_request_id(new_request_id)

    bound_inputs.clear()
    assert request.bound_group_by == (shared_region, bound_country, shared_month)
    assert copied.bound_group_by == request.bound_group_by
    assert copied.request_id == new_request_id


def test_old_request_defaults_are_unchanged() -> None:
    """Preserve the legacy group-by names and default to no bound inputs."""
    old_request = MetricFlowQueryRequest.create(metric_names=["sales"], group_by_names=["customer__country"])

    assert old_request.bound_group_by is None
    assert old_request.group_by_names == ["customer__country"]

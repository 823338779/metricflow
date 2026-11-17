from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import replace

import pytest
from metricflow_semantics.errors.error_classes import InvalidQueryException
from metricflow_semantics.specs.bound_group_by_parameter import (
    BoundGroupByInput,
    BoundGroupByParameter,
    MetricGroupByBinding,
)
from metricflow_semantics.specs.query_param_implementations import DimensionOrEntityParameter, TimeDimensionParameter

from metricflow.engine.metricflow_engine import (
    MetricFlowEngine,
    MetricFlowQueryRequest,
    MetricFlowQueryType,
    MetricFlowRequestId,
)
from tests_metricflow.engine import test_value_mapping_query
from tests_metricflow.fixtures.manifest_fixtures import MetricFlowEngineTestFixture, SemanticManifestSetup

logger = logging.getLogger(__name__)
mapping_engine = test_value_mapping_query.mapping_engine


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


@pytest.mark.parametrize("mode", ["saved_query", "dimension_values", "min_max", "no_group_by", "distinct"])
def test_bound_engine_rejects_unsupported_modes(
    mode: str, mf_engine_test_fixture_mapping: Mapping[SemanticManifestSetup, MetricFlowEngineTestFixture]
) -> None:
    """Reject modes unsupported by native bindings before building a plan."""
    engine = mf_engine_test_fixture_mapping[SemanticManifestSetup.SIMPLE_MANIFEST].metricflow_engine
    request = MetricFlowQueryRequest.create(
        metric_names=["bookings"],
        bound_group_by=(
            BoundGroupByParameter(
                "instant", (MetricGroupByBinding("bookings", DimensionOrEntityParameter("booking__is_instant")),)
            ),
        ),
    )
    if mode == "saved_query":
        request = replace(request, saved_query_name="p0_booking", metric_names=None)
    elif mode == "dimension_values":
        request = replace(request, query_type=MetricFlowQueryType.DIMENSION_VALUES)
    elif mode == "min_max":
        request = replace(request, min_max_only=True)
    elif mode == "no_group_by":
        request = replace(request, apply_group_by=False)
    else:
        request = replace(request, metric_names=None)
    with pytest.raises(InvalidQueryException, match="bound_group_by"):
        engine.explain(request)


def test_bound_execution_uses_public_key(mapping_engine: MetricFlowEngine) -> None:
    """Execute a native bound query and expose its public output key."""
    request = MetricFlowQueryRequest.create(
        metric_names=["requests_count"],
        bound_group_by=(
            BoundGroupByParameter(
                "status", (MetricGroupByBinding("requests_count", DimensionOrEntityParameter("request__status")),)
            ),
        ),
    )
    explanation = mapping_engine.explain(request)
    result = mapping_engine.query(request)
    assert result.result_df is not None
    assert result.result_df.column_names == ("status", "requests_count")
    assert result.sql == explanation.sql_statement.sql

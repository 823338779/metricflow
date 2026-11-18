from __future__ import annotations

import logging
from dataclasses import replace
from datetime import datetime

import pytest
from metricflow_semantics.errors.error_classes import InvalidQueryException
from metricflow_semantics.model.semantic_manifest_lookup import SemanticManifestLookup
from metricflow_semantics.specs.bound_group_by_parameter import BoundGroupByParameter, MetricGroupByBinding
from metricflow_semantics.specs.query_param_implementations import (
    DimensionOrEntityParameter,
    MetricParameter,
    OrderByParameter,
    TimeDimensionParameter,
)
from metricflow_semantics.sql.sql_bind_parameters import SqlBindParameterSet

from metricflow.data_table.column_types import CellValue
from metricflow.data_table.mf_table import MetricFlowDataTable
from metricflow.dataflow.optimizer.dataflow_optimizer_factory import DataflowPlanOptimization
from metricflow.engine.metricflow_engine import MetricFlowEngine, MetricFlowQueryRequest, OutputColumnOrderMode
from metricflow.protocols.sql_client import SqlClient
from metricflow.sql.optimizer.optimization_levels import SqlOptimizationLevel
from tests_metricflow.fixtures.manifest_fixtures import MetricFlowEngineTestFixture

logger = logging.getLogger(__name__)


@pytest.fixture(params=[False, True], ids=["dfs", "passthrough"])
def query_options(request: pytest.FixtureRequest) -> frozenset[DataflowPlanOptimization]:
    """Exercise both metric evaluation planners with otherwise identical optimizations."""
    options = DataflowPlanOptimization.enabled_optimizations() - {
        DataflowPlanOptimization.PASSTHROUGH_METRIC_EVALUATION
    }
    if request.param:
        options |= {DataflowPlanOptimization.PASSTHROUGH_METRIC_EVALUATION}
    return frozenset(options)


@pytest.fixture(params=[SqlOptimizationLevel.O4, SqlOptimizationLevel.O5], ids=["subquery", "cte"])
def sql_level(request: pytest.FixtureRequest) -> SqlOptimizationLevel:
    """Exercise both SQL conversion routes."""
    return request.param


@pytest.fixture
def fact_engine(bound_fixture: MetricFlowEngineTestFixture) -> MetricFlowEngine:
    """Populate separate facts with overlapping, one-sided and null country keys."""
    engine = bound_fixture.metricflow_engine
    client = engine._sql_client
    client.execute("CREATE SCHEMA IF NOT EXISTS test")
    client.execute(
        "CREATE OR REPLACE TABLE test.orders AS SELECT * FROM (VALUES "
        "(1,2,10,DATE '2024-01-01'), (1,3,20,DATE '2024-01-02'), "
        "(4,4,30,DATE '2024-02-01'), (2,5,40,DATE '2024-02-02')) t(buyer_id,seller_id,amount,ds)"
    )
    client.execute(
        "CREATE OR REPLACE TABLE test.refunds AS SELECT * FROM (VALUES "
        "(1,2,1,DATE '2024-01-01'), (1,3,2,DATE '2024-01-02'), "
        "(4,4,3,DATE '2024-02-01'), (2,5,4,DATE '2024-02-02')) t(buyer_id,seller_id,amount,ds)"
    )
    for entity in ("buyer", "seller"):
        client.execute(
            f"CREATE OR REPLACE TABLE test.{entity} AS SELECT * FROM "
            "(VALUES (1,'CN'),(2,'US'),(3,'JP'),(4,NULL),(5,'DE')) t(id,country)"
        )
    return engine


def _country_request(
    paths: tuple[tuple[str, str], ...],
    query_options: frozenset[DataflowPlanOptimization],
    sql_level: SqlOptimizationLevel,
) -> MetricFlowQueryRequest:
    return MetricFlowQueryRequest.create(
        metric_names=[metric for metric, _ in paths],
        bound_group_by=(
            BoundGroupByParameter(
                "country",
                tuple(MetricGroupByBinding(metric, DimensionOrEntityParameter(path)) for metric, path in paths),
            ),
        ),
        dataflow_plan_optimizations=query_options,
        sql_optimization_level=sql_level,
    )


def _rows(table: MetricFlowDataTable, keys: tuple[str, ...]) -> dict[tuple[CellValue, ...], dict[str, CellValue]]:
    rows = [dict(zip(table.column_names, row)) for row in table.rows]
    result = {tuple(row[key] for key in keys): row for row in rows}
    assert len(result) == len(rows), "The complete public key must identify exactly one row"
    return result


def test_cross_fact_null_alignment_and_single_fetch(
    fact_engine: MetricFlowEngine,
    query_options: frozenset[DataflowPlanOptimization],
    sql_level: SqlOptimizationLevel,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep all raw keys and missing values, fetching only once after all roots align."""
    request = _country_request((("sales", "buyer__country"), ("refunds", "seller__country")), query_options, sql_level)
    calls: list[str] = []
    original = fact_engine._sql_client.query

    def query(stmt: str, sql_bind_parameter_set: SqlBindParameterSet = SqlBindParameterSet()) -> MetricFlowDataTable:
        calls.append(stmt)
        return original(stmt, sql_bind_parameter_set)

    monkeypatch.setattr(fact_engine._sql_client, "query", query)
    fact_engine.explain(request)
    assert calls == []
    result = fact_engine.query(request)
    assert len(calls) == 1
    assert result.result_df is not None
    assert _rows(result.result_df, ("country",)) == {
        ("CN",): {"country": "CN", "sales": 30, "refunds": None},
        ("US",): {"country": "US", "sales": 40, "refunds": 1},
        ("JP",): {"country": "JP", "sales": None, "refunds": 2},
        ("DE",): {"country": "DE", "sales": None, "refunds": 4},
        (None,): {"country": None, "sales": 30, "refunds": 3},
    }
    limited = fact_engine.query(replace(request, order_by_names=["country"], limit=2))
    assert limited.result_df is not None
    assert [row["country"] for row in _rows(limited.result_df, ("country",)).values()] == ["CN", "DE"]


@pytest.mark.parametrize("level", [SqlOptimizationLevel.O0, SqlOptimizationLevel.O4, SqlOptimizationLevel.O5])
@pytest.mark.parametrize("ordering", ["original", "alias", "structured"])
@pytest.mark.parametrize("filtered", [False, True])
def test_aliased_metric_ordering_uses_computation_column(
    fact_engine: MetricFlowEngine,
    level: SqlOptimizationLevel,
    ordering: str,
    filtered: bool,
) -> None:
    """Sort before output aliasing while retaining shared filters and the final alias."""
    metric = MetricParameter("sales", alias="total_sales")
    request = MetricFlowQueryRequest.create(
        metrics=[metric],
        bound_group_by=(
            BoundGroupByParameter(
                "country", (MetricGroupByBinding("sales", DimensionOrEntityParameter("buyer__country")),)
            ),
        ),
        order_by_names=["-sales" if ordering == "original" else "-total_sales"] if ordering != "structured" else None,
        order_by=[OrderByParameter(metric, descending=True)] if ordering == "structured" else None,
        where_constraints=["{{ Dimension('metric_time') }} >= '2024-01-02'"] if filtered else None,
        sql_optimization_level=level,
    )
    result = fact_engine.query(request)
    assert result.result_df is not None
    assert result.result_df.column_names == ("country", "total_sales")
    assert result.result_df.rows[0] == ("US", 40)
    if filtered:
        assert result.result_df.rows == (("US", 40), (None, 30), ("CN", 20))
    else:
        assert set(result.result_df.rows[1:]) == {("CN", 30), (None, 30)}


def test_top_level_source_and_derived_ratio_keep_independent_paths(
    fact_engine: MetricFlowEngine,
    query_options: frozenset[DataflowPlanOptimization],
    sql_level: SqlOptimizationLevel,
) -> None:
    """Derived and ratio inputs inherit their root even when the source is also requested."""
    request = _country_request(
        (("sales", "buyer__country"), ("adjusted_sales", "seller__country"), ("sales_ratio", "seller__country")),
        query_options,
        sql_level,
    )
    result = fact_engine.query(request)
    assert result.result_df is not None
    rows = _rows(result.result_df, ("country",))
    assert set(rows) == {("CN",), ("US",), ("JP",), ("DE",), (None,)}
    assert rows[("CN",)] == {"country": "CN", "sales": 30, "adjusted_sales": None, "sales_ratio": None}
    assert rows[("US",)] == {"country": "US", "sales": 40, "adjusted_sales": 20, "sales_ratio": 10}
    assert rows[(None,)] == {"country": None, "sales": 30, "adjusted_sales": 60, "sales_ratio": 30}
    assert rows[("JP",)]["adjusted_sales"] == 40 and rows[("JP",)]["sales_ratio"] == 20
    assert rows[("DE",)]["adjusted_sales"] == 80 and rows[("DE",)]["sales_ratio"] == 40


def test_shared_filter_time_and_complete_key(
    fact_engine: MetricFlowEngine,
    query_options: frozenset[DataflowPlanOptimization],
    sql_level: SqlOptimizationLevel,
) -> None:
    """Apply the shared predicate and time bounds to both differently grouped facts."""
    request = _country_request(
        (("sales", "buyer__country"), ("refunds", "seller__country"), ("adjusted_sales", "seller__country")),
        query_options,
        sql_level,
    )
    assert request.bound_group_by is not None
    request = replace(
        request,
        bound_group_by=(*request.bound_group_by, TimeDimensionParameter("metric_time", grain="day")),
        where_constraints=["{{ Dimension('buyer__country') }} = 'CN'"],
        time_constraint_start=datetime(2024, 1, 2),
        time_constraint_end=datetime(2024, 1, 31),
    )
    result = fact_engine.query(request)
    assert result.result_df is not None
    assert _rows(result.result_df, ("country", "metric_time__day")) == {
        ("CN", datetime(2024, 1, 2)): {
            "country": "CN",
            "metric_time__day": datetime(2024, 1, 2),
            "sales": 20,
            "refunds": None,
            "adjusted_sales": None,
        },
        ("JP", datetime(2024, 1, 2)): {
            "country": "JP",
            "metric_time__day": datetime(2024, 1, 2),
            "sales": None,
            "refunds": 2,
            "adjusted_sales": 40,
        },
    }


def test_invalid_derived_inherited_path_fails(fact_engine: MetricFlowEngine) -> None:
    """A path valid for one derived input must not silently omit the other input."""
    path = TimeDimensionParameter("order__ds", grain="day")
    ordinary = fact_engine.query(MetricFlowQueryRequest.create(metric_names=["sales"], group_by=[path]))
    assert ordinary.result_df is not None and ordinary.result_df.rows
    request = MetricFlowQueryRequest.create(
        metric_names=["sales", "net_sales"],
        bound_group_by=(
            BoundGroupByParameter(
                "day", tuple(MetricGroupByBinding(metric, path) for metric in ("sales", "net_sales"))
            ),
        ),
    )
    with pytest.raises(InvalidQueryException, match="net_sales"):
        fact_engine.query(request)


def test_cumulative_and_conversion_match_aligned_ordinary_queries(
    simple_semantic_manifest_lookup: SemanticManifestLookup,
    sql_client: SqlClient,
    create_source_tables: None,
    query_options: frozenset[DataflowPlanOptimization],
    sql_level: SqlOptimizationLevel,
) -> None:
    """Reuse established window/conversion fixtures and independently align complete daily keys."""
    engine = MetricFlowEngine(simple_semantic_manifest_lookup, sql_client)
    metrics = ("trailing_2_months_revenue", "visit_buy_conversion_rate_7days")
    request = MetricFlowQueryRequest.create(
        metric_names=metrics,
        bound_group_by=(
            BoundGroupByParameter(
                "day",
                tuple(
                    MetricGroupByBinding(metric, TimeDimensionParameter("metric_time", grain="day"))
                    for metric in metrics
                ),
            ),
        ),
        time_constraint_start=datetime(2020, 1, 1),
        time_constraint_end=datetime(2020, 1, 5),
        dataflow_plan_optimizations=query_options,
        sql_optimization_level=sql_level,
    )
    expected: dict[tuple[CellValue, ...], dict[str, CellValue]] = {}
    for metric in metrics:
        ordinary = engine.query(
            replace(request, metric_names=[metric], bound_group_by=None, group_by_names=["metric_time__day"])
        )
        assert ordinary.result_df is not None and ordinary.result_df.rows
        assert any(row[metric] is not None for row in _rows(ordinary.result_df, ("metric_time__day",)).values())
        for key, row in _rows(ordinary.result_df, ("metric_time__day",)).items():
            expected.setdefault(key, {"day": key[0], **{name: None for name in metrics}})[metric] = row[metric]
    bound = engine.query(request)
    assert bound.result_df is not None
    assert _rows(bound.result_df, ("day",)) == expected


@pytest.mark.parametrize("duplicate", [False, True], ids=["opposite-paths", "repeated-source"])
def test_two_public_keys_with_interleaved_shared_time(
    fact_engine: MetricFlowEngine,
    query_options: frozenset[DataflowPlanOptimization],
    sql_level: SqlOptimizationLevel,
    duplicate: bool,
) -> None:
    """Align full tuples, retaining two output slots even when their sources are identical."""
    request = _country_request((("sales", "buyer__country"), ("refunds", "seller__country")), query_options, sql_level)
    assert request.bound_group_by is not None
    request = replace(
        request,
        bound_group_by=(
            *request.bound_group_by,
            TimeDimensionParameter("metric_time", grain="month"),
            BoundGroupByParameter(
                "counterparty",
                (
                    MetricGroupByBinding(
                        "sales", DimensionOrEntityParameter("buyer__country" if duplicate else "seller__country")
                    ),
                    MetricGroupByBinding(
                        "refunds", DimensionOrEntityParameter("seller__country" if duplicate else "buyer__country")
                    ),
                ),
            ),
        ),
        output_column_order_mode=OutputColumnOrderMode.INPUT_ORDER,
    )
    result = fact_engine.query(request).result_df
    assert result is not None
    assert result.column_names == ("country", "metric_time__month", "counterparty", "sales", "refunds")
    january, february = datetime(2024, 1, 1), datetime(2024, 2, 1)
    expected = (
        {
            ("CN", january, "CN", 30, None),
            ("US", january, "US", None, 1),
            ("JP", january, "JP", None, 2),
            ("US", february, "US", 40, None),
            ("DE", february, "DE", None, 4),
            (None, february, None, 30, 3),
        }
        if duplicate
        else {
            ("CN", january, "US", 10, None),
            ("CN", january, "JP", 20, None),
            ("US", january, "CN", None, 1),
            ("JP", january, "CN", None, 2),
            ("US", february, "DE", 40, None),
            ("DE", february, "US", None, 4),
            (None, february, None, 30, 3),
        }
    )
    assert len(result.rows) == len(expected)
    assert set(result.rows) == expected


@pytest.mark.parametrize("empty", ["refunds", "all"])
def test_empty_facts_preserve_bound_schema_and_missing_values(
    fact_engine: MetricFlowEngine,
    query_options: frozenset[DataflowPlanOptimization],
    sql_level: SqlOptimizationLevel,
    empty: str,
) -> None:
    """Do not lose the surviving fact or fabricate a row when every fact is empty."""
    fact_engine._sql_client.execute("DELETE FROM test.refunds")
    if empty == "all":
        fact_engine._sql_client.execute("DELETE FROM test.orders")
    request = _country_request((("sales", "buyer__country"), ("refunds", "seller__country")), query_options, sql_level)
    result = fact_engine.query(request).result_df
    assert result is not None
    assert result.column_names == ("country", "sales", "refunds")
    expected = set() if empty == "all" else {("CN", 30, None), ("US", 40, None), (None, 30, None)}
    assert len(result.rows) == len(expected)
    assert set(result.rows) == expected


def test_repeated_requests_do_not_leak_paths_or_null_filters(
    fact_engine: MetricFlowEngine,
    query_options: frozenset[DataflowPlanOptimization],
    sql_level: SqlOptimizationLevel,
) -> None:
    """Changing paths and predicates on one engine must not mutate an earlier request."""
    buyer = _country_request((("sales", "buyer__country"), ("refunds", "buyer__country")), query_options, sql_level)
    seller = _country_request((("sales", "seller__country"), ("refunds", "seller__country")), query_options, sql_level)
    expected: set[tuple[CellValue, ...]] = {("CN", 30, 3), ("US", 40, 4), (None, 30, 3)}
    scenarios: tuple[tuple[MetricFlowQueryRequest, set[tuple[CellValue, ...]]], ...] = (
        (buyer, expected),
        (seller, {("US", 10, 1), ("JP", 20, 2), ("DE", 40, 4), (None, 30, 3)}),
        (replace(buyer, where_constraints=["{{ Dimension('buyer__country') }} IS NULL"]), {(None, 30, 3)}),
        (replace(buyer, where_constraints=["{{ Dimension('buyer__country') }} = 'missing'"]), set()),
        (buyer, expected),
    )
    for request, rows in scenarios:
        result = fact_engine.query(request).result_df
        assert result is not None
        assert result.column_names == ("country", "sales", "refunds")
        assert len(result.rows) == len(rows)
        assert set(result.rows) == rows


def test_distinct_source_time_paths_align_at_explicit_month_grain(
    fact_engine: MetricFlowEngine,
    query_options: frozenset[DataflowPlanOptimization],
    sql_level: SqlOptimizationLevel,
) -> None:
    """Group order and refund dates under one public month, then sort and limit once."""
    request = _country_request((("sales", "buyer__country"), ("refunds", "seller__country")), query_options, sql_level)
    assert request.bound_group_by is not None
    request = replace(
        request,
        bound_group_by=(
            *request.bound_group_by,
            BoundGroupByParameter(
                "period",
                (
                    MetricGroupByBinding("sales", TimeDimensionParameter("order__ds", grain="month")),
                    MetricGroupByBinding("refunds", TimeDimensionParameter("refund__ds", grain="month")),
                ),
            ),
        ),
        order_by_names=["period", "country"],
        limit=2,
    )
    result = fact_engine.query(request).result_df
    assert result is not None
    assert result.column_names == ("country", "period", "sales", "refunds")
    assert result.rows == (("CN", datetime(2024, 1, 1), 30, None), ("JP", datetime(2024, 1, 1), None, 2))


def test_nested_derived_roots_inherit_their_own_paths(
    fact_engine: MetricFlowEngine,
    query_options: frozenset[DataflowPlanOptimization],
    sql_level: SqlOptimizationLevel,
) -> None:
    """A nested formula inherits its root's path even when its inner metric is also requested."""
    request = _country_request(
        (("sales", "buyer__country"), ("net_sales", "seller__country"), ("double_net_sales", "buyer__country")),
        query_options,
        sql_level,
    )
    request = replace(request, output_column_order_mode=OutputColumnOrderMode.INPUT_ORDER)
    result = fact_engine.query(request).result_df
    assert result is not None
    assert result.column_names == ("country", "sales", "net_sales", "double_net_sales")
    assert len(result.rows) == 5
    assert set(result.rows) == {
        ("CN", 30, None, 54),
        ("US", 40, 9, 72),
        ("JP", None, 18, None),
        ("DE", None, 36, None),
        (None, 30, 27, 54),
    }

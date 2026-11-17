from __future__ import annotations

import logging
from typing import Sequence, Tuple

import duckdb
import pytest
from _pytest.fixtures import FixtureRequest
from metricflow_semantics.sql.sql_bind_parameters import SqlBindParameterSet
from metricflow_semantics.sql.sql_exprs import SqlStringExpression
from metricflow_semantics.sql.sql_table import SqlTable
from metricflow_semantics.test_helpers.config_helpers import MetricFlowTestConfiguration
from metricflow_semantics.test_helpers.snapshot_helpers import assert_snapshot_text_equal

from metricflow.protocols.sql_client import SqlClient
from metricflow.sql.optimizer.column_pruning.column_pruner import SqlColumnPrunerOptimizer
from metricflow.sql.optimizer.optimization_levels import SqlGenerationOptionSet, SqlOptimizationLevel
from metricflow.sql.optimizer.rewriting_sub_query_reducer import SqlRewritingSubQueryReducer
from metricflow.sql.optimizer.table_alias_simplifier import SqlTableAliasSimplifier
from metricflow.sql.render.big_query import BigQuerySqlPlanRenderer
from metricflow.sql.render.duckdb_renderer import DuckDbSqlPlanRenderer
from metricflow.sql.render.postgres import PostgresSQLSqlPlanRenderer
from metricflow.sql.render.sql_plan_renderer import SqlPlanRenderer
from metricflow.sql.sql_cte_node import SqlCteAliasMapping, SqlCteNode
from metricflow.sql.sql_plan import SqlPlan, SqlPlanNode, SqlSelectColumn
from metricflow.sql.sql_select_node import SqlOrderByDescription, SqlSelectStatementNode
from metricflow.sql.sql_table_node import SqlTableNode
from metricflow.sql.sql_union_node import SqlUnionDistinctNode

logger = logging.getLogger(__name__)


def _select(source: SqlPlanNode, columns: Sequence[str] = ("country",)) -> SqlSelectStatementNode:
    return SqlSelectStatementNode.create(
        description="Read union keys",
        select_columns=tuple(SqlSelectColumn.from_column_reference("src", column) for column in columns),
        from_source=source,
        from_source_alias="src",
    )


@pytest.fixture(scope="module")
def union_sources(
    sql_client: SqlClient, mf_test_configuration: MetricFlowTestConfiguration
) -> Tuple[SqlSelectStatementNode, ...]:
    """Build real tables with overlapping keys, NULLs, and distinct composite keys."""
    sources = []
    for index, values in enumerate(("('CN', 1), ('CN', 2), (NULL, 0)", "('CN', 1), ('US', 3), (NULL, 0)")):
        table = SqlTable(schema_name=mf_test_configuration.mf_system_schema, table_name=f"union_source_{index}")
        sql_client.execute(f"CREATE TABLE {table.sql} (country VARCHAR, detail INTEGER)")
        sql_client.execute(f"INSERT INTO {table.sql} VALUES {values}")
        sources.append(_select(SqlTableNode.create(table), ("country", "detail")))
    return tuple(sources)


def test_union_distinct_keeps_null_and_removes_duplicate_keys(
    sql_client: SqlClient, union_sources: Tuple[SqlSelectStatementNode, ...]
) -> None:
    """The UNION key set includes unmatched and NULL keys exactly once."""
    node = SqlUnionDistinctNode.create(tuple(_select(source) for source in union_sources))
    rendered = sql_client.sql_plan_renderer.render_sql_plan(SqlPlan(node))
    rows = sql_client.query(rendered.sql, rendered.bind_parameter_set).rows
    assert set(rows) == {("CN",), ("US",), (None,)}
    assert len(rows) == 3


@pytest.mark.parametrize("level", tuple(SqlOptimizationLevel))
def test_union_preserves_parameters_and_column_order(level: SqlOptimizationLevel) -> None:
    """Each operand keeps its binding and its explicit projection order."""
    sources = []
    for index in range(2):
        key = f"detail_{index}"
        source = SqlTableNode.create(SqlTable(schema_name=None, table_name=f"source_{index}"))
        sources.append(
            _select(source, ("detail", "country")).with_where_clause(
                SqlStringExpression.create(
                    sql_expr=f"src.detail = ${key}",
                    bind_parameter_set=SqlBindParameterSet.create_from_dict({key: index + 2}),
                    used_columns=("detail",),
                )
            )
        )
    node: SqlPlanNode = SqlUnionDistinctNode.create(sources)
    for optimizer in SqlGenerationOptionSet.options_for_level(level, use_column_alias_in_group_by=True).optimizers:
        node = optimizer.optimize(node)
    rendered = DuckDbSqlPlanRenderer().render_sql_plan(SqlPlan(node))
    assert rendered.bind_parameter_set.param_dict == {"detail_0": 2, "detail_1": 3}
    # The repository's SqlClient fixture rejects bindings, so execute through DuckDB's native parameter API.
    with duckdb.connect() as connection:
        connection.execute("CREATE TABLE source_0 AS SELECT 'CN' AS country, 2 AS detail")
        connection.execute("CREATE TABLE source_1 AS SELECT 'US' AS country, 3 AS detail")
        result = connection.execute(rendered.sql, rendered.bind_parameter_set.param_dict)
        assert tuple(column[0] for column in result.description) == ("detail", "country")
        assert set(result.fetchall()) == {(2, "CN"), (3, "US")}


@pytest.mark.parametrize("level", tuple(SqlOptimizationLevel))
@pytest.mark.parametrize("use_cte", (False, True))
def test_union_survives_all_sql_optimization_levels(
    sql_client: SqlClient,
    union_sources: Tuple[SqlSelectStatementNode, ...],
    level: SqlOptimizationLevel,
    use_cte: bool,
) -> None:
    """Dropping a UNION key early must not collapse distinct tuples to fewer rows."""
    union = SqlUnionDistinctNode.create(tuple(_select(source, ("country", "detail")) for source in union_sources))
    node: SqlPlanNode = _select(union)
    if use_cte:
        node = SqlSelectStatementNode.create(
            description="Read union CTE",
            select_columns=(SqlSelectColumn.from_column_reference("keys", "country"),),
            from_source=SqlTableNode.create(SqlTable(schema_name=None, table_name="keys")),
            from_source_alias="keys",
            cte_sources=(SqlCteNode.create(select_statement=union, cte_alias="keys"),),
        )
    for optimizer in SqlGenerationOptionSet.options_for_level(level, use_column_alias_in_group_by=True).optimizers:
        node = optimizer.optimize(node)
    rendered = sql_client.sql_plan_renderer.render_sql_plan(SqlPlan(node))
    rows = sql_client.query(rendered.sql, rendered.bind_parameter_set).rows
    assert len(rows) == 4
    assert rows.count(("CN",)) == 2
    assert set(rows) == {("CN",), ("US",), (None,)}


def test_union_copy_and_parent_replacement(union_sources: Tuple[SqlSelectStatementNode, ...]) -> None:
    """Copy and replacement preserve ordered projections and independent branches."""
    node = SqlUnionDistinctNode.create(union_sources)
    copied = node.copy()
    assert copied is not node
    assert all(original is not copy for original, copy in zip(node.sources, copied.sources))
    replacement = node.with_new_parents(tuple(reversed(union_sources)))
    assert replacement.sources == tuple(reversed(union_sources))
    assert replacement.parent_nodes == replacement.sources
    assert replacement.nearest_select_columns(SqlCteAliasMapping()) == union_sources[1].select_columns
    assert replacement.as_select_node is None


@pytest.mark.parametrize("level", tuple(SqlOptimizationLevel))
def test_union_operand_local_cte_and_limit(
    sql_client: SqlClient, union_sources: Tuple[SqlSelectStatementNode, ...], level: SqlOptimizationLevel
) -> None:
    """Each operand can reuse a local CTE alias and order/limit its own rows."""
    sources = tuple(
        SqlSelectStatementNode.create(
            description="Limited operand",
            select_columns=source.select_columns,
            from_source=SqlTableNode.create(SqlTable(schema_name=None, table_name="branch")),
            from_source_alias="src",
            cte_sources=(SqlCteNode.create(source, "branch"),),
            order_bys=(SqlOrderByDescription(source.select_columns[1].reference_from("src"), desc=True),),
            limit=1,
        )
        for source in union_sources
    )
    node: SqlPlanNode = SqlUnionDistinctNode.create(sources)
    for optimizer in SqlGenerationOptionSet.options_for_level(level, use_column_alias_in_group_by=True).optimizers:
        node = optimizer.optimize(node)
    rendered = sql_client.sql_plan_renderer.render_sql_plan(SqlPlan(node))
    assert set(sql_client.query(rendered.sql).rows) == {("CN", 2), ("US", 3)}


def test_union_optimizers_visit_operands(union_sources: Tuple[SqlSelectStatementNode, ...]) -> None:
    """Keeping the UNION boundary still permits pruning, reducing, and alias rewriting inside it."""
    node = SqlUnionDistinctNode.create(tuple(_select(source) for source in union_sources))
    pruned = SqlColumnPrunerOptimizer().optimize(node)
    for operand in pruned.parent_nodes:
        inner_select = operand.parent_nodes[0].as_select_node
        assert inner_select is not None
        assert tuple(column.column_alias for column in inner_select.select_columns) == ("country",)
    reduced = SqlRewritingSubQueryReducer().optimize(node)
    assert all(operand.parent_nodes[0].as_sql_table_node is not None for operand in reduced.parent_nodes)
    simplified = SqlTableAliasSimplifier().optimize(node)
    assert "src.country" not in DuckDbSqlPlanRenderer().render_sql_plan(SqlPlan(simplified)).sql


def test_union_as_cte_root_can_be_optimized(union_sources: Tuple[SqlSelectStatementNode, ...]) -> None:
    """A CTE visitor must descend into its UNION definition rather than revisit itself."""
    cte = SqlCteNode.create(SqlUnionDistinctNode.create(union_sources), "keys")
    reduced = SqlRewritingSubQueryReducer().optimize(cte)
    assert len(reduced.parent_nodes[0].parent_nodes) == 2


def test_union_rejects_incompatible_sources(union_sources: Tuple[SqlSelectStatementNode, ...]) -> None:
    """UNION requires at least two inputs with the same nonempty ordered aliases."""
    with pytest.raises(ValueError, match="at least two"):
        SqlUnionDistinctNode.create(union_sources[:1])
    with pytest.raises(ValueError, match="column"):
        SqlUnionDistinctNode.create((union_sources[0], _select(union_sources[1])))
    with pytest.raises(ValueError, match="column"):
        SqlUnionDistinctNode.create((union_sources[0], _select(union_sources[1], ("detail", "country"))))
    with pytest.raises(ValueError, match="column"):
        SqlUnionDistinctNode.create(tuple(source.with_select_columns(()) for source in union_sources))


@pytest.mark.parametrize(
    "renderer",
    (DuckDbSqlPlanRenderer(), PostgresSQLSqlPlanRenderer(), BigQuerySqlPlanRenderer()),
    ids=("DuckDB", "Postgres", "BigQuery"),
)
def test_union_render_snapshot(
    request: FixtureRequest, mf_test_configuration: MetricFlowTestConfiguration, renderer: SqlPlanRenderer
) -> None:
    """Render structured operands with local CTEs, limits, and bound expressions."""
    sources = []
    for index in range(2):
        table = SqlTableNode.create(SqlTable(schema_name=None, table_name=f"source_{index}"))
        source = _select(table, ("country", "detail"))
        sources.append(
            SqlSelectStatementNode.create(
                description="Select union branch",
                select_columns=source.select_columns,
                from_source=SqlTableNode.create(SqlTable(schema_name=None, table_name="branch")),
                from_source_alias="src",
                cte_sources=(SqlCteNode.create(source, "branch"),),
                where=SqlStringExpression.create(
                    sql_expr=f"detail = :detail_{index}",
                    bind_parameter_set=SqlBindParameterSet.create_from_dict({f"detail_{index}": index}),
                ),
                limit=2,
            )
        )
    rendered = renderer.render_sql_plan(SqlPlan(_select(SqlUnionDistinctNode.create(sources))))
    assert rendered.bind_parameter_set.param_dict == {"detail_0": 0, "detail_1": 1}
    assert_snapshot_text_equal(
        request=request,
        snapshot_configuration=mf_test_configuration,
        group_id="SqlPlan",
        snapshot_id="union_distinct",
        snapshot_text=rendered.sql,
        snapshot_file_extension=".sql",
    )

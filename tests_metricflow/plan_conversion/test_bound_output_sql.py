from __future__ import annotations

import logging

import duckdb
import pytest
from metricflow_semantics.instances import DimensionInstance, InstanceSet, MetricInstance
from metricflow_semantics.model.semantic_manifest_lookup import SemanticManifestLookup
from metricflow_semantics.specs.bound_output_key_spec import BoundOutputKeySpec
from metricflow_semantics.specs.bound_query_spec import BoundKeySource
from metricflow_semantics.specs.column_assoc import ColumnAssociation
from metricflow_semantics.specs.dimension_spec import DimensionSpec
from metricflow_semantics.specs.dunder_column_association_resolver import DunderColumnAssociationResolver
from metricflow_semantics.specs.metric_spec import MetricSpec
from metricflow_semantics.sql.sql_table import SqlTable

from metricflow.dataflow.nodes.combine_bound_output import BoundParentBinding, CombineBoundOutputNode
from metricflow.dataflow.nodes.read_sql_source import ReadSqlSourceNode
from metricflow.dataset.sql_dataset import SqlDataSet
from metricflow.plan_conversion.to_sql_plan.dataflow_to_sql import DataflowToSqlPlanConverter
from metricflow.sql.optimizer.optimization_levels import SqlGenerationOptionSet, SqlOptimizationLevel
from metricflow.sql.render.duckdb_renderer import DuckDbSqlPlanRenderer
from metricflow.sql.sql_plan import SqlSelectColumn
from metricflow.sql.sql_select_node import SqlSelectStatementNode
from metricflow.sql.sql_table_node import SqlTableNode
from metricflow_semantic_interfaces.references import MetricModelReference

logger = logging.getLogger(__name__)


def _node(count: int, duplicate: bool = False) -> CombineBoundOutputNode:
    keys = tuple(
        BoundOutputKeySpec(element_name=name, position=i, kind="categorical", grain=None)
        for i, name in enumerate(("country", "detail"))
    )
    parents = []
    bindings = []
    for i in range(count):
        specs = tuple(DimensionSpec(element_name=f"source_{i}_{j}", entity_links=()) for j in range(2))
        metric = MetricSpec.create(element_name=f"metric_{i}")
        instances = InstanceSet(
            dimension_instances=tuple(
                DimensionInstance(spec=spec, associated_columns=(ColumnAssociation(f"raw_{j}"),), defined_from=())
                for j, spec in enumerate(specs)
            ),
            metric_instances=(
                MetricInstance(
                    spec=metric,
                    associated_columns=(ColumnAssociation("value"),),
                    defined_from=MetricModelReference(metric.element_name),
                ),
            ),
        )
        sql = SqlSelectStatementNode.create(
            description="Parent",
            select_columns=tuple(
                SqlSelectColumn.from_column_reference("src", name) for name in ("raw_0", "raw_1", "value")
            ),
            from_source=SqlTableNode.create(SqlTable(schema_name=None, table_name=f"branch_{i}")),
            from_source_alias="src",
        )
        parents.append(ReadSqlSourceNode.create(SqlDataSet(instance_set=instances, sql_select_node=sql)))
        bindings.append(
            BoundParentBinding(
                tuple(BoundKeySource(key, specs[0 if duplicate else j]) for j, key in enumerate(keys)), (metric,)
            )
        )
    return CombineBoundOutputNode.create(parents, keys, tuple(bindings))


def _sql(
    node: CombineBoundOutputNode, lookup: SemanticManifestLookup, level: SqlOptimizationLevel, use_cte: bool
) -> str:
    result = DataflowToSqlPlanConverter(DunderColumnAssociationResolver(), lookup).convert_using_specifics(
        node,
        None,
        frozenset((*node.parent_nodes, node)) if use_cte else frozenset(),
        SqlGenerationOptionSet.options_for_level(level, False).optimizers,
    )
    assert result.instance_set.spec_set.bound_output_key_specs == node.output_keys
    return DuckDbSqlPlanRenderer().render_sql_plan(result.sql_plan).sql


@pytest.mark.parametrize("count", (2, 3))
@pytest.mark.parametrize("empty", ("none", "one", "all"))
@pytest.mark.parametrize("use_cte", (False, True))
@pytest.mark.parametrize("level", tuple(SqlOptimizationLevel))
def test_bound_output_two_and_three_branches_align_null_safe(
    simple_semantic_manifest_lookup: SemanticManifestLookup,
    count: int,
    empty: str,
    use_cte: bool,
    level: SqlOptimizationLevel,
) -> None:
    """Align complete tuples, including NULLs and missing branch values."""
    sql = _sql(_node(count), simple_semantic_manifest_lookup, level, use_cte)
    with duckdb.connect() as conn:
        expected: dict[tuple[object, ...], list[object]] = {}
        for i in range(count):
            conn.execute(f"CREATE TABLE branch_{i}(raw_0 VARCHAR, raw_1 VARCHAR, value INT)")
            if empty == "all" or (empty == "one" and i == 0):
                continue
            for key in ((None, None), ("CN", "a"), ("CN", str(i))):
                conn.execute(f"INSERT INTO branch_{i} VALUES (?, ?, ?)", (*key, i + 1))
                expected.setdefault(key, [None] * count)[i] = i + 1
        rows = conn.execute(sql).fetchall()
        assert len(rows) == len(expected)
        assert set(rows) == {(*key, *values) for key, values in expected.items()}


def test_single_branch_projects_without_join_or_union(simple_semantic_manifest_lookup: SemanticManifestLookup) -> None:
    """One branch needs only public-key projection."""
    sql = _sql(_node(1), simple_semantic_manifest_lookup, SqlOptimizationLevel.O0, False)
    assert "JOIN" not in sql and "UNION" not in sql
    with duckdb.connect() as conn:
        conn.execute("CREATE TABLE branch_0 AS SELECT 'CN' raw_0, 'a' raw_1, 10 AS value")
        assert conn.execute(sql).fetchall() == [("CN", "a", 10)]


def test_duplicate_source_columns_keep_output_names(simple_semantic_manifest_lookup: SemanticManifestLookup) -> None:
    """Two public slots may read the same actual associated source column."""
    sql = _sql(_node(1, duplicate=True), simple_semantic_manifest_lookup, SqlOptimizationLevel.O5, True)
    with duckdb.connect() as conn:
        conn.execute("CREATE TABLE branch_0 AS SELECT 'CN' raw_0, 'a' raw_1, 10 AS value")
        result = conn.execute(sql)
        assert tuple(column[0] for column in result.description) == ("country", "detail", "metric_0")
        assert result.fetchall() == [("CN", "CN", 10)]


@pytest.mark.parametrize("use_cte", (False, True))
@pytest.mark.parametrize("level", tuple(SqlOptimizationLevel))
def test_bound_output_preserves_parent_parameters(
    simple_semantic_manifest_lookup: SemanticManifestLookup, use_cte: bool, level: SqlOptimizationLevel
) -> None:
    """Repeated branch references retain native bind parameters through optimization."""
    from metricflow_semantics.sql.sql_bind_parameters import SqlBindParameterSet
    from metricflow_semantics.sql.sql_exprs import SqlStringExpression

    node = _node(2)
    parents = []
    for i, parent in enumerate(node.parent_nodes):
        assert type(parent) is ReadSqlSourceNode
        data_set = parent.data_set
        parents.append(
            ReadSqlSourceNode.create(
                SqlDataSet(
                    instance_set=data_set.instance_set,
                    sql_select_node=data_set.checked_sql_select_node.with_where_clause(
                        SqlStringExpression.create(
                            sql_expr=f"src.value = $value_{i}",
                            bind_parameter_set=SqlBindParameterSet.create_from_dict({f"value_{i}": i + 1}),
                            used_columns=("value",),
                        )
                    ),
                )
            )
        )
    node = node.with_new_parents(parents)
    result = DataflowToSqlPlanConverter(
        DunderColumnAssociationResolver(), simple_semantic_manifest_lookup
    ).convert_using_specifics(
        node,
        None,
        frozenset((*node.parent_nodes, node)) if use_cte else frozenset(),
        SqlGenerationOptionSet.options_for_level(level, False).optimizers,
    )
    statement = DuckDbSqlPlanRenderer().render_sql_plan(result.sql_plan)
    assert statement.bind_parameter_set.param_dict == {"value_0": 1, "value_1": 2}
    with duckdb.connect() as conn:
        for i in range(2):
            conn.execute(f"CREATE TABLE branch_{i}(raw_0 VARCHAR, raw_1 VARCHAR, value INT)")
            conn.execute(f"INSERT INTO branch_{i} VALUES (NULL, NULL, {i + 1}), ('excluded', 'a', 99)")
        assert conn.execute(statement.sql, statement.bind_parameter_set.param_dict).fetchall() == [(None, None, 1, 2)]

from __future__ import annotations

import logging

from metricflow_semantics.specs.column_assoc import ColumnAssociationResolver
from metricflow_semantics.sql.sql_join_type import SqlJoinType

from metricflow.dataflow.nodes.combine_bound_output import CombineBoundOutputNode
from metricflow.dataset.sql_dataset import SqlDataSet
from metricflow.plan_conversion.to_sql_plan.sql_join_builder import ColumnEqualityDescription, SqlPlanJoinBuilder
from metricflow.sql.sql_plan import SqlSelectColumn
from metricflow.sql.sql_select_node import SqlSelectStatementNode
from metricflow.sql.sql_union_node import SqlUnionDistinctNode

logger = logging.getLogger(__name__)


def build_bound_output_sql(
    node: CombineBoundOutputNode,
    parents: tuple[SqlDataSet, ...],
    column_resolver: ColumnAssociationResolver,
    aliases: tuple[str, ...],
    key_alias: str,
) -> SqlDataSet:
    """Project public keys, then align complete grouped tuples with null-safe left joins."""
    output_instances = node.resolve_output_instance_set(
        tuple(parent.instance_set for parent in parents), column_resolver
    )
    assert len(aliases) == len(parents)
    key_names = tuple(column_resolver.resolve_spec(key).column_name for key in node.output_keys)
    projections: list[SqlSelectStatementNode] = []
    metric_names: list[tuple[str, ...]] = []
    for parent, binding, alias in zip(parents, node.parent_bindings, aliases):
        source_columns = {
            instance.spec: instance.associated_column.column_name
            for instance in (*parent.instance_set.linkable_instances, *parent.instance_set.metric_instances)
        }
        key_sources = {source.output_key: source.source_spec for source in binding.key_sources}
        columns = tuple(
            SqlSelectColumn.from_column_reference(alias, source_columns[key_sources[key]]).copy_with_new_alias(name)
            for key, name in zip(node.output_keys, key_names)
        )
        names = tuple(column_resolver.resolve_spec(spec).column_name for spec in binding.metric_specs)
        metric_names.append(names)
        columns += tuple(
            SqlSelectColumn.from_column_reference(alias, source_columns[spec]).copy_with_new_alias(name)
            for spec, name in zip(binding.metric_specs, names)
        )
        projections.append(
            SqlSelectStatementNode.create(
                description="Project bound output keys and metrics",
                select_columns=columns,
                from_source=parent.checked_sql_select_node,
                from_source_alias=alias,
            )
        )
    if len(projections) == 1:
        return SqlDataSet(instance_set=output_instances, sql_select_node=projections[0])

    # Deduplicate full tuples before joining; NULL tuples must occur only once.
    keys = SqlUnionDistinctNode.create(
        tuple(
            SqlSelectStatementNode.create(
                description="Bound branch keys",
                select_columns=tuple(SqlSelectColumn.from_column_reference(alias, name) for name in key_names),
                from_source=projection,
                from_source_alias=alias,
            )
            for projection, alias in zip(projections, aliases)
        )
    )
    joins = tuple(
        SqlPlanJoinBuilder.make_column_equality_sql_join_description(
            right_source_node=projection,
            left_source_alias=key_alias,
            right_source_alias=alias,
            column_equality_descriptions=tuple(ColumnEqualityDescription(name, name, True) for name in key_names),
            join_type=SqlJoinType.LEFT_OUTER,
        )
        for projection, alias in zip(projections, aliases)
    )
    return SqlDataSet(
        instance_set=output_instances,
        sql_select_node=SqlSelectStatementNode.create(
            description=node.description,
            select_columns=tuple(SqlSelectColumn.from_column_reference(key_alias, name) for name in key_names)
            + tuple(
                SqlSelectColumn.from_column_reference(alias, name)
                for alias, names in zip(aliases, metric_names)
                for name in names
            ),
            from_source=keys,
            from_source_alias=key_alias,
            join_descs=joins,
        ),
    )

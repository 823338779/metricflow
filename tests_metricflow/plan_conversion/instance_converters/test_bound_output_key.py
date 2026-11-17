from __future__ import annotations

import logging
from typing import Mapping

from metricflow_semantics.instances import BoundOutputKeyInstance, InstanceSet
from metricflow_semantics.specs.bound_output_key_spec import BoundOutputKeySpec
from metricflow_semantics.specs.column_assoc import ColumnAssociation
from metricflow_semantics.specs.dunder_column_association_resolver import DunderColumnAssociationResolver
from metricflow_semantics.specs.order_by_spec import OrderBySpec
from metricflow_semantics.specs.query_spec import InputSpecOrder
from metricflow_semantics.specs.spec_set import InstanceSpecSet
from metricflow_semantics.sql.sql_exprs import SqlColumnReferenceExpression, SqlStringExpression

from metricflow.dataflow.nodes.filter_elements import SelectorNode
from metricflow.dataflow.nodes.order_by_limit import OrderByLimitNode
from metricflow.dataflow.nodes.read_sql_source import ReadSqlSourceNode
from metricflow.dataflow.nodes.write_to_data_table import WriteToResultDataTableNode
from metricflow.dataset.sql_dataset import SqlDataSet
from metricflow.plan_conversion.to_sql_plan.dataflow_to_subquery import DataflowNodeToSqlSubqueryVisitor
from metricflow.plan_conversion.to_sql_plan.output_column_orderer import InputOrderPreservingOrderer
from metricflow.sql.sql_plan import SqlSelectColumn
from metricflow.sql.sql_select_node import SqlSelectStatementNode
from tests_metricflow.fixtures.manifest_fixtures import MetricFlowEngineTestFixture, SemanticManifestSetup

logger = logging.getLogger(__name__)


def test_bound_keys_pass_selector_sort_limit_and_sink(
    mf_engine_test_fixture_mapping: Mapping[SemanticManifestSetup, MetricFlowEngineTestFixture],
) -> None:
    """Existing downstream nodes consume public keys without interpreting them as source dimensions."""
    fixture = mf_engine_test_fixture_mapping[SemanticManifestSetup.SIMPLE_MANIFEST]
    source_select = fixture.read_node_mapping["bookings_source"].data_set.checked_sql_select_node
    keys = tuple(
        BoundOutputKeySpec(element_name=name, position=index, kind="categorical", grain=None)
        for index, name in enumerate(("country", "country_copy"))
    )
    instances = InstanceSet(
        bound_output_key_instances=tuple(
            BoundOutputKeyInstance(spec=key, associated_columns=(ColumnAssociation(key.element_name),))
            for key in reversed(keys)
        )
    )
    source = ReadSqlSourceNode.create(
        SqlDataSet(
            instance_set=instances,
            sql_select_node=SqlSelectStatementNode.create(
                description="Aligned public keys",
                select_columns=tuple(
                    SqlSelectColumn(expr=SqlStringExpression.create("'US'"), column_alias=key.element_name)
                    for key in reversed(keys)
                ),
                from_source=source_select.from_source,
                from_source_alias="source",
            ),
        )
    )
    selector = SelectorNode.create(parent_node=source, include_specs=InstanceSpecSet(bound_output_key_specs=keys))
    sorted_node = OrderByLimitNode.create(
        parent_node=selector, order_by_specs=(OrderBySpec(instance_spec=keys[0], descending=True),), limit=7
    )
    visitor = DataflowNodeToSqlSubqueryVisitor(
        column_association_resolver=DunderColumnAssociationResolver(),
        semantic_manifest_lookup=fixture.semantic_manifest_lookup,
        output_column_orderer=InputOrderPreservingOrderer(InputSpecOrder(group_by_item_specs=keys, metric_specs=())),
    )
    sorted_data_set = visitor.get_output_data_set(sorted_node)
    assert sorted_data_set.instance_set == instances
    sorted_select = sorted_data_set.checked_sql_select_node
    assert sorted_select.limit == 7
    assert sorted_select.order_bys[0].desc
    assert sorted_select.order_bys[0].expr.matches(
        SqlColumnReferenceExpression.from_column_reference(
            table_alias=sorted_select.from_source_alias, column_name="country"
        )
    )
    sink = visitor.get_output_data_set(WriteToResultDataTableNode.create(parent_node=sorted_node))
    assert [column.column_alias for column in sink.checked_sql_select_node.select_columns] == [
        "country",
        "country_copy",
    ]
    assert sink.instance_set.dimension_instances == ()

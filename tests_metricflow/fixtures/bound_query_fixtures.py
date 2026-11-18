from __future__ import annotations

import logging
import textwrap

import pytest
from metricflow_semantics.specs.bound_group_by_parameter import BoundGroupByParameter, MetricGroupByBinding
from metricflow_semantics.specs.query_param_implementations import DimensionOrEntityParameter
from metricflow_semantics.specs.query_spec import MetricFlowQuerySpec
from metricflow_semantics.test_helpers.example_project_configuration import (
    EXAMPLE_PROJECT_CONFIGURATION_YAML_CONFIG_FILE,
)

from metricflow.dataflow.dataflow_plan import DataflowPlanNode
from metricflow.protocols.sql_client import SqlClient
from metricflow_semantic_interfaces.parsing.dir_to_model import parse_yaml_files_to_validation_ready_semantic_manifest
from metricflow_semantic_interfaces.parsing.objects import YamlConfigFile
from tests_metricflow.fixtures.manifest_fixtures import MetricFlowEngineTestFixture

logger = logging.getLogger(__name__)


@pytest.fixture
def bound_fixture(sql_client: SqlClient) -> MetricFlowEngineTestFixture:
    """A sales source with independently reachable buyer and seller country paths."""
    yaml = textwrap.dedent(
        """\
    semantic_model:
      name: orders
      node_relation: {schema_name: test, alias: orders}
      defaults: {agg_time_dimension: ds}
      primary_entity: order
      entities:
        - {name: buyer, type: foreign, expr: buyer_id}
        - {name: seller, type: foreign, expr: seller_id}
      measures:
        - {name: sales, agg: sum, expr: amount, create_metric: true}
        - {name: sales_count, agg: sum, expr: '1', create_metric: true}
      dimensions:
        - name: ds
          type: time
          type_params: {time_granularity: day}
    ---
    metric:
      name: adjusted_sales
      description: Derived sales
      type: derived
      type_params:
        expr: sales * 2
        metrics: [{name: sales}]
    ---
    metric:
      name: sales_ratio
      description: Ratio sales
      type: ratio
      type_params: {numerator: {name: sales}, denominator: {name: sales_count}}
    ---
    metric:
      name: net_sales
      description: Derived metric across separate facts
      type: derived
      type_params:
        expr: sales - refunds
        metrics: [{name: sales}, {name: refunds}]
    ---
    metric:
      name: double_net_sales
      description: Nested derived metric across separate facts
      type: derived
      type_params:
        expr: net_sales * 2
        metrics: [{name: net_sales}]
    ---
    semantic_model:
      name: refunds
      node_relation: {schema_name: test, alias: refunds}
      defaults: {agg_time_dimension: ds}
      primary_entity: refund
      entities:
        - {name: buyer, type: foreign, expr: buyer_id}
        - {name: seller, type: foreign, expr: seller_id}
      measures:
        - {name: refunds, agg: sum, expr: amount, create_metric: true}
      dimensions:
        - name: ds
          type: time
          type_params: {time_granularity: day}
    """
    )
    for entity in ("buyer", "seller"):
        yaml += textwrap.dedent(
            f"""\
        ---
        semantic_model:
          name: {entity}
          node_relation: {{schema_name: test, alias: {entity}}}
          entities:
            - {{name: {entity}, type: primary, expr: id}}
          dimensions:
            - {{name: country, type: categorical}}
        """
        )
    manifest = parse_yaml_files_to_validation_ready_semantic_manifest(
        [EXAMPLE_PROJECT_CONFIGURATION_YAML_CONFIG_FILE, YamlConfigFile(filepath="bound_context", contents=yaml)],
        apply_transformations=True,
    ).semantic_manifest
    return MetricFlowEngineTestFixture.from_parameters(sql_client, manifest)


def bound_query(fixture: MetricFlowEngineTestFixture, paths: tuple[tuple[str, str], ...]) -> MetricFlowQuerySpec:
    """Parse requested roots and their independent country paths."""
    return fixture.query_parser.parse_and_validate_query(
        metric_names=tuple(metric for metric, _ in paths),
        bound_group_by=(
            BoundGroupByParameter(
                "country",
                tuple(MetricGroupByBinding(metric, DimensionOrEntityParameter(path)) for metric, path in paths),
            ),
        ),
    ).query_spec


def nodes(root: DataflowPlanNode) -> tuple[DataflowPlanNode, ...]:
    """Visit each distinct DAG node once."""
    seen: dict[DataflowPlanNode, None] = {}
    pending = [root]
    while pending:
        node = pending.pop()
        if node not in seen:
            seen[node] = None
            pending.extend(node.parent_nodes)
    return tuple(seen)

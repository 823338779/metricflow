from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Optional, Sequence, Tuple

from metricflow_semantics.dag.id_prefix import IdPrefix, StaticIdPrefix
from metricflow_semantics.toolkit.visitor import VisitorOutputT
from typing_extensions import override

from metricflow.sql.sql_cte_node import SqlCteAliasMapping
from metricflow.sql.sql_plan import SqlPlanNode, SqlPlanNodeVisitor, SqlSelectColumn
from metricflow.sql.sql_select_node import SqlSelectStatementNode
from metricflow.sql.sql_table_node import SqlTableNode

logger = logging.getLogger(__name__)


@dataclass(frozen=True, eq=False)
class SqlUnionDistinctNode(SqlPlanNode):
    """Combine aligned SELECT projections, removing duplicate complete rows (including NULLs)."""

    # Every source projects the same ordered aliases; all columns participate in duplicate elimination.
    sources: Tuple[SqlSelectStatementNode, ...]

    def __post_init__(self) -> None:
        """Validate the ordered projection and DAG-parent contracts."""
        super().__post_init__()
        if len(self.sources) < 2:
            raise ValueError("UNION DISTINCT requires at least two sources")
        column_aliases = tuple(column.column_alias for column in self.sources[0].select_columns)
        if not column_aliases or any(
            tuple(column.column_alias for column in source.select_columns) != column_aliases
            for source in self.sources[1:]
        ):
            raise ValueError("UNION DISTINCT sources must have the same nonempty ordered column aliases")
        if self.parent_nodes != self.sources:
            raise ValueError("UNION DISTINCT parents must match its sources")

    @staticmethod
    def create(sources: Sequence[SqlSelectStatementNode]) -> SqlUnionDistinctNode:
        """Create a union with at least two consistently ordered key projections."""
        return SqlUnionDistinctNode(parent_nodes=tuple(sources), sources=tuple(sources))

    def with_new_parents(self, new_parent_nodes: Sequence[SqlPlanNode]) -> SqlUnionDistinctNode:
        """Replace operands after visiting them, retaining the SELECT projection contract."""
        sources = []
        for parent in new_parent_nodes:
            select_node = parent.as_select_node
            if select_node is None:
                raise ValueError("UNION DISTINCT sources must be SELECT statements")
            sources.append(select_node)
        return SqlUnionDistinctNode.create(sources)

    @classmethod
    @override
    def id_prefix(cls) -> IdPrefix:
        return StaticIdPrefix.SQL_PLAN_UNION_DISTINCT_ID_PREFIX

    @property
    @override
    def description(self) -> str:
        return "Union Distinct"

    @override
    def accept(self, visitor: SqlPlanNodeVisitor[VisitorOutputT]) -> VisitorOutputT:
        return visitor.visit_union_distinct_node(self)

    @property
    @override
    def as_select_node(self) -> Optional[SqlSelectStatementNode]:
        return None

    @property
    @override
    def as_sql_table_node(self) -> Optional[SqlTableNode]:
        return None

    @override
    def nearest_select_columns(self, cte_source_mapping: SqlCteAliasMapping) -> Sequence[SqlSelectColumn]:
        return self.sources[0].select_columns

    @override
    def copy(self) -> SqlUnionDistinctNode:
        return SqlUnionDistinctNode.create(tuple(source.copy() for source in self.sources))

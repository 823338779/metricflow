test_name: test_union_render_snapshot[BigQuery]
test_filename: test_union_node.py
docstring:
  Render structured operands with local CTEs, limits, and bound expressions.
---
-- Read union keys
SELECT
  src.country
FROM (
  (
    -- Select union branch
    WITH branch AS (
      -- Read union keys
      SELECT
        src.country
        , src.detail
      FROM source_0 src
    )

    SELECT
      src.country AS country
      , src.detail AS detail
    FROM branch src
    WHERE detail = :detail_0
    LIMIT 2
  )
  UNION DISTINCT
  (
    -- Select union branch
    WITH branch AS (
      -- Read union keys
      SELECT
        src.country
        , src.detail
      FROM source_1 src
    )

    SELECT
      src.country AS country
      , src.detail AS detail
    FROM branch src
    WHERE detail = :detail_1
    LIMIT 2
  )
) src

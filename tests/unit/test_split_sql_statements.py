from dbt.adapters.impala.connections import _split_sql_statements


class TestSplitSqlStatements:
    def test_splits_statements_at_semicolons(self):
        sql = "SELECT 1; SELECT 2;\nSELECT 3"

        assert _split_sql_statements(sql) == ["SELECT 1", "SELECT 2", "SELECT 3"]

    def test_ignores_semicolons_in_line_comments(self):
        sql = "-- Old query; kept for reference\nSELECT 1; SELECT 2;"

        assert _split_sql_statements(sql) == [
            "-- Old query; kept for reference\nSELECT 1",
            "SELECT 2",
        ]

    def test_ignores_semicolons_in_block_comments(self):
        sql = "/* Another comment;\nstill a comment */ SELECT 1; SELECT 2;"

        assert _split_sql_statements(sql) == [
            "/* Another comment;\nstill a comment */ SELECT 1",
            "SELECT 2",
        ]

    def test_ignores_semicolons_in_quoted_strings(self):
        sql = "SELECT 'hello;world' AS message; SELECT 2;"

        assert _split_sql_statements(sql) == [
            "SELECT 'hello;world' AS message",
            "SELECT 2",
        ]

    def test_preserves_grouped_query_with_comments_and_quoted_semicolons(self):
        grouped_query = """
            WITH regional_totals AS (
                SELECT
                    region,
                    SUM(CASE
                        WHEN status = 'paid;confirmed' THEN amount
                        ELSE 0
                    END) AS total_amount
                FROM orders
                -- Ignore refunds; keep positive amounts
                WHERE amount > 0 AND (region = 'EU' OR region = 'US')
                GROUP BY region
                HAVING COUNT(*) > 1
            )
            SELECT region, total_amount
            FROM regional_totals
            /* Filter aggregated totals;
               preserve the grouping above */
            WHERE total_amount > 100
            ORDER BY total_amount DESC
        """.strip()
        sql = f"{grouped_query};\n--some comment\nSELECT COUNT(*) FROM orders;"

        assert _split_sql_statements(sql) == [
            grouped_query,
            "--some comment\nSELECT COUNT(*) FROM orders",
        ]

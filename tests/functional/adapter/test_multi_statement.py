"""
Functional tests for multi-statement SQL handling in the Impala adapter.

Verifies that dbt can run models whose SQL contains semicolons inside comments
without treating those semicolons as statement boundaries — a case that
previously caused erroneous splitting and failed execution. Complements
tests/unit/test_split_sql_statements.py, which covers splitting logic in isolation.
"""

import pytest
from dbt.tests.util import run_dbt

view_with_comment_sql = """
{{ config(materialized='view') }}
-- Explanation; more explanation
select 1 as id
"""


class TestSemicolonInComment:
    @pytest.fixture(scope="class")
    def models(self):
        return {"example.sql": view_with_comment_sql}

    def test_view_with_semicolon_in_comment(self, project):
        results = run_dbt(["run"])
        assert len(results) == 1

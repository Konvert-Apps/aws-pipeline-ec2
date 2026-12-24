"""landing_page_daily / landing_page_hourly: DDL is idempotent, SQL is built per grain, refresh registers in the run."""
import unittest

import aws_background  # noqa: F401  (must load first: the pipeline modules import it circularly)
from pipeline import landing_page as lp
from pipeline import schema_migrations as sm


class RecordingCursor:
    def __init__(self):
        self.statements = []

    def execute(self, sql, params=None):
        self.statements.append(" ".join(sql.split()))

    def fetchall(self):
        return []

    def fetchone(self):
        return None


class FakeConn:
    def commit(self):
        pass


class DdlTests(unittest.TestCase):
    def test_both_tables_are_create_if_not_exists(self):
        cur = RecordingCursor()
        sm._create_summary_tables(cur, FakeConn())
        for table in ("landing_page_daily", "landing_page_hourly"):
            self.assertTrue(
                any(s.startswith(f"CREATE TABLE IF NOT EXISTS {table} (") for s in cur.statements), table
            )

    def test_hourly_key_includes_hour(self):
        cur = RecordingCursor()
        sm._create_summary_tables(cur, FakeConn())
        hourly = next(s for s in cur.statements if "CREATE TABLE IF NOT EXISTS landing_page_hourly" in s)
        self.assertIn("PRIMARY KEY (date, hour, landing_page_type, landing_page_path(191))", hourly)
        daily = next(s for s in cur.statements if "CREATE TABLE IF NOT EXISTS landing_page_daily" in s)
        self.assertIn("PRIMARY KEY (date, landing_page_type, landing_page_path(191))", daily)


class SqlTests(unittest.TestCase):
    def test_daily_sql_has_no_hour_and_no_percent_sign(self):
        sql = lp.build_landing_page_sql(hourly=False, sessions_table_exists=True, placeholders="%s,%s")
        self.assertIn("INSERT IGNORE INTO landing_page_daily_stage", sql)
        self.assertIn("product_sessions_snapshot", sql)
        self.assertNotIn("HOUR(", sql)
        # only the bound-parameter placeholders may contain a percent sign
        self.assertEqual(sql.count("%"), sql.count("%s"))

    def test_hourly_sql_groups_by_hour(self):
        sql = lp.build_landing_page_sql(hourly=True, sessions_table_exists=True, placeholders="%s")
        self.assertIn("INSERT IGNORE INTO landing_page_hourly_stage", sql)
        self.assertIn("hourly_product_sessions", sql)
        self.assertIn("HOUR(h.created_time) AS hour", sql)

    def test_missing_sessions_table_binds_two_date_lists(self):
        sql = lp.build_landing_page_sql(hourly=False, sessions_table_exists=False, placeholders="%s")
        self.assertEqual(sql.count("%s"), 2)  # orders + returns only
        with_sessions = lp.build_landing_page_sql(hourly=False, sessions_table_exists=True, placeholders="%s")
        self.assertEqual(with_sessions.count("%s"), 3)

    def test_classifier_covers_page_types(self):
        sql = lp.classify_path_sql("p")
        for label in ("Home", "Product", "Collection", "Search", "Cart", "Blog", "Page", "Other", "Unknown"):
            self.assertIn(f"'{label}'", sql)


if __name__ == "__main__":
    unittest.main()

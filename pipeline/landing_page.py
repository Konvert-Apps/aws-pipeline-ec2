"""
landing_page_daily / landing_page_hourly: orders, revenue, returns and sessions per landing page.

Row grain: (date[, hour], landing_page_type, landing_page_path).

  * Orders / revenue / cancel / refund / RTO come from shopify_orders (landing_page_path, see
    pipeline/landing_path.py) and returns_fact, attributed to the order's CREATED date / hour
    (same attribution as order_summary).
  * Sessions / add-to-cart sessions come from the products pipeline tables in the same brand DB
    (product_sessions_snapshot daily, hourly_product_sessions hourly). When those tables do not
    exist yet the session columns simply stay 0.
  * landing_page_type: the sessions side carries Shopify's own label for a path; an order path with
    no sessions row is classified from the path (Home / Product / Collection / Search / Cart / Blog /
    Page / Other, or Unknown when the order has no landing path). Using the sessions label first keeps
    order and session rows of the same page together.

Tables are created by pipeline.schema_migrations._create_summary_tables (CREATE TABLE IF NOT EXISTS).
Both refresh functions rebuild only the given dates via a stage table + merge_staging_to_main_by_date.

Definitions: gross_revenue = SUM(total_price); cancelled_amount = CANCEL + CANCEL (RTO) amounts;
refunded_amount = REFUND amounts; net_revenue = gross - cancelled - refunded (never below 0);
aov = gross / orders; conversion_rate = orders / sessions; atc_rate = atc sessions / sessions.

The SQL deliberately contains no literal percent sign (no LIKE '%..%', no date format strings) because it is
executed with bound parameters.
"""

from typing import Iterable

from pipeline.db import timed
from pipeline.shopify_orders import _dates_in_clause
from pipeline.state import logger

UNKNOWN_PATH = "(unknown)"


def _norm_path_sql(expr: str) -> str:
    """Lowercase, no trailing slash ('/' stays '/'): the shape landing_path.normalize_landing_path produces."""
    return f"IF(({expr}) = '/', '/', TRIM(TRAILING '/' FROM LOWER({expr})))"


def classify_path_sql(expr: str) -> str:
    """SQL CASE that maps a normalized landing path to a page type."""
    return f"""CASE
        WHEN {expr} = '{UNKNOWN_PATH}' THEN 'Unknown'
        WHEN {expr} = '/' THEN 'Home'
        WHEN LOCATE('/products/', {expr}) > 0 THEN 'Product'
        WHEN LEFT({expr}, 12) = '/collections' THEN 'Collection'
        WHEN LEFT({expr}, 7) = '/search' THEN 'Search'
        WHEN LEFT({expr}, 5) = '/cart' THEN 'Cart'
        WHEN LEFT({expr}, 6) = '/blogs' THEN 'Blog'
        WHEN LEFT({expr}, 6) = '/pages' THEN 'Page'
        ELSE 'Other'
    END"""


def _table_exists(cursor, table: str) -> bool:
    cursor.execute("SHOW TABLES LIKE %s", (table,))
    return bool(cursor.fetchall())


def build_landing_page_sql(hourly: bool, sessions_table_exists: bool, placeholders: str) -> str:
    """INSERT ... SELECT into the stage table.

    Bound parameters, in order: the date list for orders, the date list for returns, and (only when
    sessions_table_exists) the date list for sessions.
    """
    stage = "landing_page_hourly_stage" if hourly else "landing_page_daily_stage"
    hour_cols = ", hour" if hourly else ""
    hour_sel = ", HOUR(h.created_time) AS hour" if hourly else ""

    if sessions_table_exists:
        src = "hourly_product_sessions" if hourly else "product_sessions_snapshot"
        path_expr = _norm_path_sql("landing_page_path")
        sessions_cte = f"""
            SELECT date{hour_cols},
                   COALESCE(MAX(landing_page_type), {classify_path_sql(path_expr)}) AS landing_page_type,
                   {path_expr} AS path,
                   SUM(sessions) AS sessions,
                   SUM(sessions_with_cart_additions) AS atc
            FROM {src}
            WHERE date IN ({placeholders}) AND landing_page_path IS NOT NULL
            GROUP BY date{hour_cols}, {path_expr}
        """
    else:
        sessions_cte = f"""
            SELECT CAST(NULL AS DATE) AS date{", CAST(NULL AS UNSIGNED) AS hour" if hourly else ""},
                   CAST(NULL AS CHAR(100)) AS landing_page_type,
                   CAST(NULL AS CHAR(500)) AS path,
                   0 AS sessions, 0 AS atc
            FROM DUAL WHERE 1 = 0
        """

    order_path = _norm_path_sql(f"COALESCE(NULLIF(MAX(landing_page_path), ''), '{UNKNOWN_PATH}')")
    hour_join_o = "AND o.hour = k.hour " if hourly else ""
    hour_join_s = "AND s.hour = k.hour " if hourly else ""
    time_filter = "AND created_time IS NOT NULL" if hourly else ""

    return f"""
        INSERT IGNORE INTO {stage} (
            date{hour_cols}, landing_page_type, landing_page_path,
            sessions, sessions_with_cart_additions, total_orders, gross_revenue, net_revenue,
            cancelled_orders, refunded_orders, rto_orders, cancelled_amount, refunded_amount,
            aov, conversion_rate, atc_rate
        )
        WITH OrderHeaders AS (
            SELECT order_id,
                   created_date,
                   MIN(created_time) AS created_time,
                   {order_path} AS path,
                   SUM(COALESCE(total_price, 0)) AS price
            FROM shopify_orders
            WHERE created_date IN ({placeholders}) {time_filter}
            GROUP BY order_id, created_date
        ),
        Returns AS (
            SELECT CAST(order_id AS CHAR) AS order_id,
                   MAX(event_type = 'CANCEL') AS is_cancel,
                   MAX(event_type = 'CANCEL (RTO)') AS is_rto,
                   MAX(event_type = 'REFUND') AS is_refund,
                   SUM(CASE WHEN event_type IN ('CANCEL', 'CANCEL (RTO)') THEN amount ELSE 0 END) AS cancel_amt,
                   SUM(CASE WHEN event_type = 'REFUND' THEN amount ELSE 0 END) AS refund_amt
            FROM returns_fact
            WHERE order_created_date IN ({placeholders})
            GROUP BY CAST(order_id AS CHAR)
        ),
        Sess AS ({sessions_cte}),
        PathType AS (
            SELECT path, MAX(landing_page_type) AS sess_type FROM Sess GROUP BY path
        ),
        Ord AS (
            SELECT CAST(h.created_date AS DATE) AS odate{hour_sel},
                   COALESCE(pt.sess_type, {classify_path_sql('h.path')}) AS lp_type,
                   h.path AS opath,
                   COUNT(*) AS orders,
                   SUM(h.price) AS gross,
                   SUM(COALESCE(r.is_cancel, 0)) AS cancelled_orders,
                   SUM(COALESCE(r.is_refund, 0)) AS refunded_orders,
                   SUM(COALESCE(r.is_rto, 0)) AS rto_orders,
                   SUM(COALESCE(r.cancel_amt, 0)) AS cancelled_amount,
                   SUM(COALESCE(r.refund_amt, 0)) AS refunded_amount
            FROM OrderHeaders h
            LEFT JOIN Returns r ON r.order_id = h.order_id
            LEFT JOIN PathType pt ON pt.path = h.path
            GROUP BY odate{hour_cols}, lp_type, opath
        ),
        PageKeys AS (
            SELECT odate AS date{hour_cols}, lp_type AS landing_page_type, opath AS path FROM Ord
            UNION
            SELECT date{hour_cols}, landing_page_type, path FROM Sess
        )
        SELECT k.date{", k.hour" if hourly else ""},
               COALESCE(k.landing_page_type, 'Other'),
               k.path,
               COALESCE(s.sessions, 0),
               COALESCE(s.atc, 0),
               COALESCE(o.orders, 0),
               COALESCE(o.gross, 0),
               GREATEST(COALESCE(o.gross, 0) - COALESCE(o.cancelled_amount, 0) - COALESCE(o.refunded_amount, 0), 0),
               COALESCE(o.cancelled_orders, 0),
               COALESCE(o.refunded_orders, 0),
               COALESCE(o.rto_orders, 0),
               COALESCE(o.cancelled_amount, 0),
               COALESCE(o.refunded_amount, 0),
               CASE WHEN COALESCE(o.orders, 0) > 0 THEN o.gross / o.orders ELSE 0 END,
               CASE WHEN COALESCE(s.sessions, 0) > 0 THEN COALESCE(o.orders, 0) / s.sessions ELSE 0 END,
               CASE WHEN COALESCE(s.sessions, 0) > 0 THEN COALESCE(s.atc, 0) / s.sessions ELSE 0 END
        FROM PageKeys k
        LEFT JOIN Ord o ON o.odate = k.date {hour_join_o}AND o.lp_type = k.landing_page_type AND o.opath = k.path
        LEFT JOIN Sess s ON s.date = k.date {hour_join_s}AND s.landing_page_type = k.landing_page_type AND s.path = k.path
    """


def _refresh(cursor, connection, brand_name: str, target_dates: Iterable[str], hourly: bool) -> None:
    # Imported here to avoid a circular import (summary_incremental registers these functions).
    from pipeline.summary_incremental import merge_staging_to_main_by_date

    placeholders, params = _dates_in_clause(target_dates)
    label = "landing_page_hourly" if hourly else "landing_page_daily"
    if not params:
        logger.debug(f"[{brand_name}] {label}: no dates to rebuild")
        return

    with timed(f"[{brand_name}] {label} incremental ({len(params)} date(s))"):
        stage = f"{label}_stage"
        cursor.execute(f"DROP TABLE IF EXISTS {stage}")
        cursor.execute(f"CREATE TABLE {stage} LIKE {label}")

        sessions_src = "hourly_product_sessions" if hourly else "product_sessions_snapshot"
        has_sessions = _table_exists(cursor, sessions_src)
        sql = build_landing_page_sql(hourly, has_sessions, placeholders)
        query_params = list(params) + list(params) + (list(params) if has_sessions else [])
        cursor.execute(sql, query_params)
        connection.commit()

        merge_staging_to_main_by_date(cursor, connection, label, stage, brand_name)


def update_landing_page_daily_incremental(cursor, connection, brand_name: str, target_dates: Iterable[str]):
    """Rebuild landing_page_daily for only the affected dates."""
    _refresh(cursor, connection, brand_name, target_dates, hourly=False)


def update_landing_page_hourly_incremental(cursor, connection, brand_name: str, target_dates: Iterable[str]):
    """Rebuild landing_page_hourly for only the affected dates."""
    _refresh(cursor, connection, brand_name, target_dates, hourly=True)

"""jgb スキーマへの書き込み（psycopg2）。呼び出し側が接続とトランザクションを持つ。"""

from __future__ import annotations

import datetime as dt
import logging
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from psycopg2.extensions import connection
from psycopg2.extras import execute_values

from pipeline.jgb.collect import Dataset

logger = logging.getLogger(__name__)

SCHEMA_SQL = Path(__file__).resolve().parents[2] / "core" / "db" / "migrations" / "schema" / "jgb.sql"

Row = dict[str, Any]


def apply_schema(conn: connection) -> None:
    with conn.cursor() as cur:
        cur.execute(SCHEMA_SQL.read_text(encoding="utf-8"))


KEEP_IF_NULL = {"jgb.tap_round": {"zone"}}


def _upsert(conn: connection, table: str, rows: Iterable[Row], cols: list[str], key: list[str]) -> int:
    rows = list(rows)
    if not rows:
        return 0
    upd = [c for c in cols if c not in key]
    # ページからしか取れない列（流動性供給の対象ゾーン）は、空で上書きしない
    keep = KEEP_IF_NULL.get(table, set())
    set_clause = ", ".join(
        f"{c} = COALESCE(EXCLUDED.{c}, {table}.{c})" if c in keep else f"{c} = EXCLUDED.{c}" for c in upd
    ) if upd else ""
    if table in ("jgb.auction", "jgb.tap_round"):
        set_clause += ", updated_at = now()"
    # 値が変わらない行は書き換えない（updated_at が動くと市中残存額を古い日付から作り直してしまう）
    changed = " OR ".join(
        f"(EXCLUDED.{c} IS NOT NULL AND {table}.{c} IS DISTINCT FROM EXCLUDED.{c})" if c in keep
        else f"{table}.{c} IS DISTINCT FROM EXCLUDED.{c}"
        for c in upd
    )
    sql = (
        f"INSERT INTO {table} ({', '.join(cols)}) VALUES %s "
        f"ON CONFLICT ({', '.join(key)}) DO "
        + (f"UPDATE SET {set_clause} WHERE {changed}" if set_clause else "NOTHING")
    )
    n = 0
    with conn.cursor() as cur:
        for i in range(0, len(rows), 1000):
            execute_values(cur, sql, [tuple(r.get(c) for c in cols) for r in rows[i : i + 1000]], page_size=1000)
            n += cur.rowcount
    return n  # 追加・変更した行数


BOND_COLS = ["bond_code", "kind", "series", "coupon", "issue_date", "maturity_date"]
AUCTION_COLS = [
    "bond_code", "auction_date", "issue_date", "method", "planned_amount", "offered_amount",
    "competitive_amount", "fixed_rate_amount", "nonprice1_amount", "nonprice2_amount",
    "average_price", "average_yield", "lowest_price", "highest_yield", "allotment_ratio", "source",
]
TAP_ROUND_COLS = [
    "round", "auction_date", "issue_date", "zone", "planned_amount", "offered_amount",
    "allocated_amount", "max_spread", "average_spread", "allotment_ratio", "source",
]
TAP_ISSUE_COLS = ["round", "bond_code", "amount", "source"]
SHINMADO_COLS = ["bond_code", "offer_month", "issue_date", "issue_date_estimated", "amount", "source"]
BUYBACK_COLS = ["bond_code", "settle_date", "amount", "source"]
OTHER_ISSUE_COLS = ["bond_code", "settle_date", "amount", "source", "note"]


def write(conn: connection, ds: Dataset) -> dict[str, int]:
    """組み立てたデータを書く。Excel 由来の行はページ由来の行を上書きする。"""
    n: dict[str, int] = {}
    bonds = ds.bonds()
    # 銘柄の利率・償還日は入札から決まる。既存の銘柄も最新の値で上書きする
    n["bond"] = _upsert(conn, "jgb.bond", bonds, BOND_COLS, ["bond_code"])
    # 初回発行日は、DB にある古い入札も含めた最小にする
    n["auction"] = _upsert(conn, "jgb.auction", ds.auctions, AUCTION_COLS, ["bond_code", "auction_date"])
    n["tap_round"] = _upsert(conn, "jgb.tap_round", ds.tap_rounds, TAP_ROUND_COLS, ["round"])
    rounds = sorted({r["round"] for r in ds.tap_issues})
    with conn.cursor() as cur:
        # ページで取り直した回は、その回の銘柄を丸ごと入れ替える
        cur.execute("DELETE FROM jgb.tap_issue WHERE round = ANY(%s)", (rounds,))
    n["tap_issue"] = _upsert(conn, "jgb.tap_issue", ds.tap_issues, TAP_ISSUE_COLS, ["round", "bond_code"])
    if ds.shinmado:
        # 割り当て直した募集月だけ入れ替える（割り当てられなかった月の既存行は残す）
        months = sorted({r["offer_month"] for r in ds.shinmado})
        with conn.cursor() as cur:
            cur.execute("DELETE FROM jgb.shinmado WHERE source = 'mof_excel' AND offer_month = ANY(%s)", (months,))
        n["shinmado"] = _upsert(conn, "jgb.shinmado", ds.shinmado, SHINMADO_COLS, ["bond_code", "offer_month"])
    n["buyback"] = _upsert(conn, "jgb.buyback", ds.buybacks, BUYBACK_COLS, ["bond_code", "settle_date"])
    n["other_issue"] = _upsert(conn, "jgb.other_issue", ds.other_issues, OTHER_ISSUE_COLS, ["bond_code", "settle_date"])
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE jgb.bond b SET issue_date = a.first_issue
              FROM (SELECT bond_code, min(issue_date) AS first_issue FROM jgb.auction GROUP BY 1) a
             WHERE a.bond_code = b.bond_code AND b.issue_date <> a.first_issue
            """
        )
    return n


def insert_new(conn: connection, ds: Dataset) -> tuple[dict[str, int], dt.date | None]:
    """日次更新: 新しい行だけ足す（既にある行は書き換えない）。

    件数と、足した発行の受渡日のうち最も古い日（市中残存額を作り直す起点）を返す。
    """
    n: dict[str, int] = {}
    settle: list[dt.date] = []
    n["bond"] = _insert(conn, "jgb.bond", ds.bonds(), BOND_COLS, ["bond_code"])
    n["auction"] = _insert(conn, "jgb.auction", ds.auctions, AUCTION_COLS, ["bond_code", "auction_date"])
    n["tap_round"] = _insert(conn, "jgb.tap_round", ds.tap_rounds, TAP_ROUND_COLS, ["round"])
    n["tap_issue"] = _insert(conn, "jgb.tap_issue", ds.tap_issues, TAP_ISSUE_COLS, ["round", "bond_code"])
    n["shinmado"] = _insert(conn, "jgb.shinmado", ds.shinmado, SHINMADO_COLS, ["bond_code", "offer_month"])
    rounds = {r["round"]: r["issue_date"] for r in ds.tap_rounds}
    settle = [r["issue_date"] for r in ds.auctions] + [rounds[r["round"]] for r in ds.tap_issues if r["round"] in rounds]
    settle += [r["issue_date"] for r in ds.shinmado]
    return n, (min(settle) if settle and any(n.values()) else None)


def _insert(conn: connection, table: str, rows: Iterable[Row], cols: list[str], key: list[str]) -> int:
    rows = list(rows)
    if not rows:
        return 0
    sql = f"INSERT INTO {table} ({', '.join(cols)}) VALUES %s ON CONFLICT ({', '.join(key)}) DO NOTHING"
    with conn.cursor() as cur:
        execute_values(cur, sql, [tuple(r.get(c) for c in cols) for r in rows], page_size=1000)
        return cur.rowcount


def latest_auction_date(conn: connection) -> Any:
    with conn.cursor() as cur:
        cur.execute("SELECT max(auction_date) FROM jgb.auction")
        return cur.fetchone()[0]

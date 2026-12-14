"""国債の発行量（スキーマ jgb）の日次更新。

毎日（Cloud Run の夕方ジョブ。日銀保有の取り込みの後）:
  1. 直近のウィンドウ（入札は14日、新窓販は3か月）のうち、DB にまだ無いものだけ財務省から取る
     （pipeline.jgb.daily）。発行額が確定するページが全部出るまでは入れない
  2. 新しい行だけ jgb.* に足す（既にある行は書き換えない）
  3. 市中残存額を、新しく入ったものが効く日以降だけ作り直す（新しい発行の受渡日・新しい日銀の公表の
     基準日・新しい営業日のうち最も古い日）。自己検査を jgb.check_result に残す

    python -m pipeline.jobs.update_jgb               # 日次更新
    python -m pipeline.jobs.update_jgb --dry-run     # DB は読むだけ。取る分を表示する
"""

from __future__ import annotations

import argparse
import datetime as dt
import logging
from collections import Counter
from collections.abc import Callable
from pathlib import Path
from typing import Any

import psycopg2

from pipeline.jgb import checks, market_amount, store
from pipeline.jgb.collect import Dataset
from pipeline.jgb.daily import SHINMADO_MONTHS, WINDOW_DAYS, Have, collect_new
from pipeline.jgb.mof_client import MofClient

logger = logging.getLogger(__name__)

JST = dt.timezone(dt.timedelta(hours=9))
BOJ_WINDOW_DAYS = 30  # 日銀の公表（10日に1回、基準日の2営業日後）を見直す日数


def summarize(ds: Dataset) -> str:
    lines = [
        f"入札: {len(ds.auctions)} 件 {dict(Counter(r['source'] for r in ds.auctions))}",
        f"流動性供給: {len(ds.tap_rounds)} 回, 銘柄別 {len(ds.tap_issues)} 件",
        f"新窓販: {len(ds.shinmado)} 件, 買入消却: {len(ds.buybacks)} 件, その他の発行: {len(ds.other_issues)} 件",
        f"ページと Excel の食い違い: {len(ds.overlap_diffs)} 件",
        *[f"  {d}" for d in ds.overlap_diffs[:30]],
        f"問題: {len(ds.problems)} 件",
        *[f"  {p}" for p in ds.problems[:50]],
    ]
    return "\n".join(lines)


def _have(conn, today: dt.date) -> Have:
    """DB に既にあるもの。ウィンドウより広めに読む。"""
    since = today - dt.timedelta(days=WINDOW_DAYS + 31)
    months_ago = today - dt.timedelta(days=SHINMADO_MONTHS * 31 + 31)
    h = Have()
    with conn.cursor() as cur:
        cur.execute("SELECT bond_code, auction_date FROM jgb.auction WHERE auction_date >= %s", (since,))
        h.auctions = set(cur.fetchall())
        cur.execute(
            "SELECT r.auction_date FROM jgb.tap_round r WHERE r.auction_date >= %s"
            " AND EXISTS (SELECT 1 FROM jgb.tap_issue i WHERE i.round = r.round)",
            (since,),
        )
        h.tap_dates = {d for (d,) in cur.fetchall()}
        cur.execute(
            "SELECT DISTINCT b.kind, s.offer_month FROM jgb.shinmado s JOIN jgb.bond b USING (bond_code)"
            " WHERE s.offer_month >= %s",
            (months_ago,),
        )
        h.shinmado = set(cur.fetchall())
        cur.execute(
            "SELECT a.bond_code, b.kind, a.issue_date FROM jgb.auction a JOIN jgb.bond b USING (bond_code)"
            " WHERE b.kind IN ('2Y', '5Y', '10Y') AND a.issue_date >= %s",
            (months_ago,),
        )
        h.issues = [{"bond_code": c, "kind": k, "issue_date": d} for c, k, d in cur.fetchall()]
    return h


def run(client: MofClient, connect: Callable[[], Any], today: dt.date | None = None) -> dict[str, Any]:
    """日次更新。財務省から取る間は DB につながない（Neon は使われない接続を切ることがある）。

    ``connect`` は新しい psycopg2 の接続を返す関数。書き込みは1つのトランザクションで commit する。
    """
    today = today or dt.datetime.now(JST).date()
    conn = connect()
    try:
        have = _have(conn, today)
    finally:
        conn.close()
    ds = collect_new(client, have, today)
    conn = connect()
    try:
        with conn.cursor() as cur:
            # 12:36 と 18:00 のジョブや手動実行が重なっても、書き込みは1つずつ
            cur.execute("SELECT pg_advisory_xact_lock(hashtext('jgb.update'))")
        written, new_from = store.insert_new(conn, ds)
        since = market_amount.start_date(conn, new_from, today - dt.timedelta(days=BOJ_WINDOW_DAYS))
        n_ma = market_amount.rebuild(conn, since)
        found = checks.run(conn, ds)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    return {"written": written, "market_amount_since": str(since), "market_amount_rows": n_ma, "checks": found}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dry-run", action="store_true", help="DB は読むだけ。取る分を組み立てて表示する")
    ap.add_argument("--cache", type=Path, help="取ったファイルを置くディレクトリ")
    ap.add_argument("--interval", type=float, default=15.0, help="財務省へのアクセス間隔（秒）")
    ap.add_argument("--today", type=dt.date.fromisoformat, help="基準日（既定は日本時間の今日）")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    from core.config import settings

    client = MofClient(args.cache, interval=args.interval)
    connect = lambda: psycopg2.connect(settings.database_url)
    today = args.today or dt.datetime.now(JST).date()
    if args.dry_run:
        conn = connect()
        try:
            have = _have(conn, today)
        finally:
            conn.close()
        print(summarize(collect_new(client, have, today)))
        return
    print(run(client, connect, today))


if __name__ == "__main__":
    main()

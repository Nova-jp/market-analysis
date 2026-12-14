"""国債の発行量（スキーマ jgb）を財務省のデータで更新する。

毎日（Cloud Run の夕方ジョブ）:
  1. 財務省の Excel（入札・TB・流動性供給・新窓販）を取る
  2. Excel にまだ載っていない直近の入札・流動性供給をページから取る
     Excel が新しい月に更新された日は、重なる期間のページも取って Excel と突き合わせる
  3. jgb.* に書き、変わった日以降の市中残存額を作り直し、自己検査を jgb.check_result に残す

    python -m pipeline.jobs.update_jgb               # 日次更新
    python -m pipeline.jobs.update_jgb --dry-run --cache .cache/mof   # DB に書かず組み立てだけ
"""

from __future__ import annotations

import argparse
import datetime as dt
import logging
from collections import Counter
from pathlib import Path
from typing import Any, Callable

import psycopg2

from pipeline.jgb import checks, market_amount, store
from pipeline.jgb.collect import Dataset, collect
from pipeline.jgb.mof_client import MofClient

logger = logging.getLogger(__name__)

RECENT_DAYS = 7  # 毎日ページを読み直す日数（第Ⅱ非価格の公表待ちなどを拾う）
MARKET_AMOUNT_DAYS = 14  # 毎日作り直す市中残存額の日数（日銀保有の公表は基準日の数日後）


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


def _db_state(conn) -> dict[str, Any]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT (SELECT max(auction_date) FROM jgb.auction a JOIN jgb.bond b USING (bond_code)
                     WHERE a.source = 'mof_excel' AND b.kind <> 'TB'),
                   (SELECT max(r.auction_date) FROM jgb.tap_round r
                     WHERE EXISTS (SELECT 1 FROM jgb.tap_issue i WHERE i.round = r.round))
            """
        )
        excel_last, tap_last = cur.fetchone()
        cur.execute(
            "SELECT a.bond_code, b.kind, a.issue_date FROM jgb.auction a JOIN jgb.bond b USING (bond_code)"
            " WHERE b.kind IN ('2Y', '5Y', '10Y')"
        )
        known = [{"bond_code": c, "kind": k, "issue_date": d} for c, k, d in cur.fetchall()]
    return {"excel_last": excel_last, "tap_last": tap_last, "known_auctions": known}


def run(client: MofClient, connect: Callable[[], Any], today: dt.date | None = None) -> dict[str, Any]:
    """日次更新。財務省から取る数分の間は DB につながない（Neon は使われない接続を切ることがある）。

    ``connect`` は新しい psycopg2 の接続を返す関数。書き込みは1つのトランザクションで commit する。
    """
    today = today or dt.date.today()
    conn = connect()
    try:
        state = _db_state(conn)
    finally:
        conn.close()
    tap_since = (state["tap_last"] or today) - dt.timedelta(days=RECENT_DAYS)
    # まず直近分だけで組み立て、Excel が DB より新しければ重なり期間も取り直す
    known = state["known_auctions"]
    ds = collect(client, tap_since=tap_since, html_since=today - dt.timedelta(days=RECENT_DAYS), today=today,
                 known_auctions=known)
    if state["excel_last"] and ds.excel_auction_last and ds.excel_auction_last > state["excel_last"]:
        logger.info("Excel が更新された（%s → %s）。重なり期間のページで突き合わせる",
                    state["excel_last"], ds.excel_auction_last)
        ds = collect(client, tap_since=tap_since, html_since=None, today=today, known_auctions=known)
    conn = connect()
    try:
        started = _db_now(conn)
        written = store.write(conn, ds)
        since = market_amount.earliest_change(conn, started) or today
        since = min(since, today - dt.timedelta(days=MARKET_AMOUNT_DAYS))
        n_ma = market_amount.rebuild(conn, since)
        found = checks.run(conn, ds)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    return {"written": written, "market_amount_since": str(since), "market_amount_rows": n_ma, "checks": found}


def _db_now(conn) -> dt.datetime:
    # updated_at は DB の now() で付くので、比べる時刻も DB から取る
    with conn.cursor() as cur:
        cur.execute("SELECT now()")
        return cur.fetchone()[0]


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dry-run", action="store_true", help="DB に書かず、Excel とページから組み立てて表示する")
    ap.add_argument("--cache", type=Path, help="取ったファイルを置くディレクトリ")
    ap.add_argument("--interval", type=float, default=15.0, help="財務省へのアクセス間隔（秒）")
    ap.add_argument("--tap-since", type=dt.date.fromisoformat, default=dt.date(2025, 10, 1),
                    help="--dry-run で流動性供給のページを取り始める日")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    client = MofClient(args.cache, interval=args.interval)
    if args.dry_run:
        print(summarize(collect(client, tap_since=args.tap_since)))
        return

    from core.config import settings

    result = run(client, lambda: psycopg2.connect(settings.database_url))
    print(result)


if __name__ == "__main__":
    main()

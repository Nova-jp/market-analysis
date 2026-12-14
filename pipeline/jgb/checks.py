"""DB に入ったデータの自己検査。結果は jgb.check_result に残し、件数を返す。

Cloud Run の日次ジョブで毎回回す。LSEG との照合は scripts/maintenance/reconcile_jgb_lseg.py（手元のPC）。
"""

from __future__ import annotations

import logging
from typing import Any

from psycopg2.extensions import connection
from psycopg2.extras import execute_values

from pipeline.jgb.collect import Dataset

logger = logging.getLogger(__name__)

# (検査名, SQL)。SQL は (bond_code, ref, ours, theirs, note) を返す。1行でも返れば問題
SQL_CHECKS: list[tuple[str, str]] = [
    (
        "tap_round_total",  # 流動性供給: 銘柄別の合計 = 回の募入決定額
        """
        SELECT NULL, r.round::text, COALESCE(sum(i.amount), 0), r.allocated_amount, r.auction_date::text
          FROM jgb.tap_round r LEFT JOIN jgb.tap_issue i USING (round)
         GROUP BY r.round, r.allocated_amount, r.auction_date
        HAVING abs(COALESCE(sum(i.amount), 0) - r.allocated_amount) > 0.5
        """,
    ),
    (
        "event_after_maturity",  # 償還日以降に残高が動いている
        """
        SELECT e.bond_code, e.settle_date::text, e.amount, NULL::numeric, e.kind
          FROM jgb.supply_event e JOIN jgb.bond b USING (bond_code)
         WHERE e.settle_date >= b.maturity_date
        """,
    ),
    (
        "event_before_first_issue",  # 初回発行日より前に残高が動いている
        """
        SELECT e.bond_code, e.settle_date::text, e.amount, NULL::numeric, e.kind
          FROM jgb.supply_event e JOIN jgb.bond b USING (bond_code)
         WHERE e.settle_date < b.issue_date
        """,
    ),
    (
        "negative_outstanding",  # 残高がマイナス
        """
        SELECT bond_code, settle_date::text, outstanding, NULL::numeric, NULL
          FROM (SELECT bond_code, settle_date,
                       sum(amount) OVER (PARTITION BY bond_code ORDER BY settle_date) AS outstanding
                  FROM (SELECT bond_code, settle_date, sum(amount) AS amount
                          FROM jgb.supply_event GROUP BY 1, 2) e) x
         WHERE outstanding < -0.5
        """,
    ),
    (
        # 日銀保有が発行残高を超えている（市中残存額がマイナス）銘柄。2006年3月までの10年債はシ団引受分が
        # 財務省 Excel に無く残高が少なく出るため、ここに並ぶ。2023年前後の一部の10年債は実際に100%超
        "boj_exceeds_outstanding",
        """
        SELECT m.bond_code, min(m.trade_date)::text || '..' || max(m.trade_date)::text,
               min(m.market_amount), count(*),
               CASE WHEN b.kind = '10Y' AND b.issue_date < DATE '2006-04-01'
                    THEN 'シ団引受の時代（財務省 Excel は入札分だけ）' END
          FROM jgb.market_amount m JOIN jgb.bond b USING (bond_code)
         WHERE m.market_amount < -0.5
         GROUP BY m.bond_code, b.kind, b.issue_date
        """,
    ),
    (
        "nonprice_too_large",  # 非価格競争の額が競争入札より大きい（読み取り誤りの典型）
        """
        SELECT bond_code, auction_date::text, COALESCE(nonprice1_amount, 0) + COALESCE(nonprice2_amount, 0),
               competitive_amount, source
          FROM jgb.auction
         WHERE COALESCE(nonprice1_amount, 0) + COALESCE(nonprice2_amount, 0) > competitive_amount
        """,
    ),
    (
        "missing_nonprice2",  # 第Ⅱ非価格の制度がある年限・期間で値が無い（ページ未公表のまま等）
        """
        SELECT a.bond_code, a.auction_date::text, NULL::numeric, NULL::numeric, a.source
          FROM jgb.auction a JOIN jgb.bond b USING (bond_code)
         WHERE b.kind IN ('2Y', '5Y', '10Y', '20Y', '30Y', '40Y')
           AND a.auction_date >= DATE '2006-01-01'
           AND a.nonprice2_amount IS NULL
           AND a.source = 'mof_html'
        """,
    ),
]


def run(conn: connection, ds: Dataset | None = None) -> dict[str, int]:
    rows: list[tuple[Any, ...]] = []
    counts: dict[str, int] = {}
    with conn.cursor() as cur:
        for name, sql in SQL_CHECKS:
            cur.execute(sql)
            found = cur.fetchall()
            counts[name] = len(found)
            rows += [(name, *r) for r in found]
    if ds is not None:
        counts["collect_problem"] = len(ds.problems)
        rows += [("collect_problem", None, None, None, None, p) for p in ds.problems]
        counts["page_vs_excel"] = len(ds.overlap_diffs)
        rows += [
            ("page_vs_excel", code, f"{d} {field}", _num(a), _num(b), None)
            for code, d, field, a, b in ds.overlap_diffs
        ]
    if rows:
        with conn.cursor() as cur:
            # 前回までに同じ内容（検査名・銘柄・参照）を記録していれば足さない（既知の項目が毎日増えないように）
            execute_values(
                cur,
                """
                INSERT INTO jgb.check_result (check_name, bond_code, ref, ours, theirs, note)
                SELECT v.c, v.b, v.r, v.o::numeric, v.t::numeric, v.n
                  FROM (VALUES %s) AS v(c, b, r, o, t, n)
                 WHERE NOT EXISTS (SELECT 1 FROM jgb.check_result x
                                    WHERE x.check_name = v.c AND x.bond_code IS NOT DISTINCT FROM v.b
                                      AND x.ref IS NOT DISTINCT FROM v.r)
                """,
                rows,
            )
    for name, n in counts.items():
        (logger.warning if n else logger.info)("check %s: %d", name, n)
    return counts


def _num(v: Any) -> float | None:
    return float(v) if isinstance(v, (int, float)) else None

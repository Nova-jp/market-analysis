"""市中残存額（jgb.market_amount）を作り直す。

市中残存額 = 発行残高（jgb.supply_event の受渡日までの累計） − 日銀保有。
日銀保有は、trade_date 以前で最新の基準日の公表（public.boj_holdings）を使う。
公表は全銘柄のスナップショットなので、その基準日に載っていない銘柄は保有 0 とする。
TB は日銀の銘柄別の公表が無いので、日銀保有と市中残存額は NULL（発行残高だけ持つ）。
営業日は public.bond_data の trade_date（JSDA の公表日）。償還日以降の行は作らない。
"""

from __future__ import annotations

import datetime as dt

from psycopg2.extensions import connection

_INSERT = """
WITH days AS (
    SELECT DISTINCT trade_date FROM public.bond_data WHERE trade_date >= %(since)s
),
ev AS (
    SELECT bond_code, settle_date, sum(amount) AS amount FROM jgb.supply_event GROUP BY 1, 2
),
cum AS (
    SELECT bond_code,
           settle_date AS d0,
           lead(settle_date) OVER w AS d1,
           sum(amount) OVER w AS outstanding
      FROM ev
    WINDOW w AS (PARTITION BY bond_code ORDER BY settle_date)
),
snaps AS (
    SELECT data_date AS s0, lead(data_date) OVER (ORDER BY data_date) AS s1
      FROM (SELECT DISTINCT data_date FROM public.boj_holdings) x
)
INSERT INTO jgb.market_amount (trade_date, bond_code, outstanding, boj_holding, boj_date, market_amount)
SELECT d.trade_date, c.bond_code, c.outstanding,
       CASE WHEN b.kind <> 'TB' THEN COALESCE(h.face_value, 0) END,
       CASE WHEN b.kind <> 'TB' THEN s.s0 END,
       CASE WHEN b.kind <> 'TB' THEN c.outstanding - COALESCE(h.face_value, 0) END
  FROM days d
  JOIN cum c ON c.d0 <= d.trade_date AND (c.d1 IS NULL OR d.trade_date < c.d1)
  JOIN jgb.bond b ON b.bond_code = c.bond_code AND d.trade_date < b.maturity_date
  LEFT JOIN snaps s ON s.s0 <= d.trade_date AND (s.s1 IS NULL OR d.trade_date < s.s1)
  LEFT JOIN public.boj_holdings h ON h.data_date = s.s0 AND h.bond_code = c.bond_code
 WHERE c.outstanding <> 0
"""


def rebuild(conn: connection, since: dt.date) -> int:
    """``since`` 以降の営業日を作り直す。件数を返す。"""
    with conn.cursor() as cur:
        cur.execute("DELETE FROM jgb.market_amount WHERE trade_date >= %s", (since,))
        cur.execute(_INSERT, {"since": since})
        return cur.rowcount


def start_date(conn: connection, new_supply_from: dt.date | None, window_start: dt.date) -> dt.date:
    """日次更新で市中残存額を作り直す起点。次のうち最も古い日:

    - 新しく足した発行（入札・流動性供給・新窓販）の受渡日
    - 使っている日銀の基準日が、今の最新の基準日と違う日（新しい公表が入った日。ウィンドウ内で探す）
    - 市中残存額の最終日の翌日（新しい営業日）
    """
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT (SELECT max(trade_date) + 1 FROM jgb.market_amount),
                   (SELECT min(m.trade_date)
                      FROM (SELECT trade_date, max(boj_date) AS used FROM jgb.market_amount
                             WHERE trade_date >= %(w)s AND boj_date IS NOT NULL GROUP BY 1) m
                     WHERE m.used IS DISTINCT FROM
                           (SELECT max(data_date) FROM public.boj_holdings WHERE data_date <= m.trade_date))
            """,
            {"w": window_start},
        )
        next_day, boj_changed = cur.fetchone()
    cands = [d for d in (new_supply_from, boj_changed, next_day) if d is not None]
    return min(cands) if cands else window_start

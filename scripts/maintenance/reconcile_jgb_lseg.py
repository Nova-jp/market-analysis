"""jgb の発行残高を LSEG の AMT_OS（財投債込みの最新残高）と全銘柄で照合する。

LSEG Workspace のデスクトップセッションが要るので、Cloud Run ではなく手元の PC で月1回回す。
LSEG のデータは再配布できないので、照合の結果（差のある銘柄の一覧）だけを表示・保存する。

    python scripts/maintenance/reconcile_jgb_lseg.py                # 表示だけ
    python scripts/maintenance/reconcile_jgb_lseg.py --save         # jgb.check_result にも残す
    python scripts/maintenance/reconcile_jgb_lseg.py --csv out.csv  # 全銘柄の比較を CSV に
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import sys
from pathlib import Path

import psycopg2
from psycopg2.extras import execute_values

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

TOLERANCE = 0.5  # 億円。新窓販は 0.0005 億円単位なので、丸めの差はこれで吸収する

# jgb の種類 -> LSEG RIC の末尾2桁（JP{回号4桁}00{2桁}=）
RIC_SUFFIX = {"2Y": "42", "5Y": "45", "10Y": "67", "20Y": "69", "30Y": "68", "40Y": "54", "GX5Y": "57", "GX10Y": "58"}


def ric(kind: str, series: int) -> str:
    return f"JP{series:04d}00{RIC_SUFFIX[kind]}="


def load_ours(conn, asof: dt.date) -> list[tuple[str, str, int, float]]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT b.bond_code, b.kind, b.series, COALESCE(sum(e.amount), 0)
              FROM jgb.bond b LEFT JOIN jgb.supply_event e
                ON e.bond_code = b.bond_code AND e.settle_date <= %(d)s
             WHERE b.maturity_date > %(d)s AND b.issue_date <= %(d)s AND b.kind = ANY(%(kinds)s)
             GROUP BY 1, 2, 3 ORDER BY 1
            """,
            {"d": asof, "kinds": list(RIC_SUFFIX)},
        )
        return [(c, k, s, float(a)) for c, k, s, a in cur.fetchall()]


def load_lseg(rics: list[str]) -> dict[str, float]:
    import lseg.data as ld

    ld.open_session()
    try:
        out: dict[str, float] = {}
        for i in range(0, len(rics), 200):
            df = ld.get_data(rics[i : i + 200], ["AMT_OS"])
            for _, row in df.iterrows():
                v = row.get("AMT_OS")
                if v is not None and v == v:
                    out[row["Instrument"]] = float(v) / 100  # 百万円 -> 億円
        return out
    finally:
        ld.close_session()


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--asof", type=dt.date.fromisoformat, default=dt.date.today())
    ap.add_argument("--save", action="store_true", help="差を jgb.check_result に残す")
    ap.add_argument("--csv", type=Path, help="全銘柄の比較を書き出す")
    args = ap.parse_args()

    from core.config import settings

    conn = psycopg2.connect(settings.database_url)
    try:
        ours = load_ours(conn, args.asof)
        theirs = load_lseg([ric(k, s) for _, k, s, _ in ours])
        rows, diffs = [], []
        for code, kind, series, amt in ours:
            r = ric(kind, series)
            lseg = theirs.get(r)
            rows.append((code, r, amt, lseg, None if lseg is None else round(amt - lseg, 4)))
            if lseg is None or abs(amt - lseg) > TOLERANCE:
                diffs.append(rows[-1])
        ok = len(rows) - len(diffs)
        print(f"{args.asof}: 現存 {len(rows)} 銘柄のうち一致 {ok}、不一致・LSEG に無し {len(diffs)}")
        for code, r, amt, lseg, d in diffs:
            print(f"  {code} {r:>13} jgb={amt:>12,.4f} lseg={'-' if lseg is None else f'{lseg:,.4f}':>14} 差={d}")
        if args.csv:
            with args.csv.open("w", newline="", encoding="utf-8") as f:
                w = csv.writer(f)
                w.writerow(["bond_code", "ric", "jgb", "lseg", "diff"])
                w.writerows(rows)
        if args.save:
            with conn.cursor() as cur:
                execute_values(
                    cur,
                    "INSERT INTO jgb.check_result (check_name, bond_code, ref, ours, theirs, note) VALUES %s",
                    [("lseg_amt_os", c, str(args.asof), a, l, None if l is not None else "LSEG に無い")
                     for c, _, a, l, _ in diffs],
                )
            conn.commit()
    finally:
        conn.close()


if __name__ == "__main__":
    main()

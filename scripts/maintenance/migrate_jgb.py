"""旧 public.bond_auction / bond_market_amount から jgb スキーマへの1回限りの移行。

    python scripts/maintenance/migrate_jgb.py --cache DIR --lseg-aoh lseg_aoh.json --backup-dir DIR           # 件数だけ表示
    python scripts/maintenance/migrate_jgb.py --cache DIR --lseg-aoh lseg_aoh.json --backup-dir DIR --execute # 書き込む

入れるもの:
- 財務省 Excel・ページから組み立てた全データ（pipeline.jgb.collect）
- 流動性供給の銘柄別（2007-04〜2025-09）: 旧 public.bond_auction の tap 行。
  回ごとの合計が財務省 Excel と全回一致、銘柄別も LSEG と一致することを確認済み。
- 2003〜2010年の買入消却: 財務省の詳細は国会図書館アーカイブにしか無いので、LSEG の残高の減少で補う。
  LSEG は現存銘柄しか返さないので、償還済み銘柄の分は欠ける。
- 入札外の発行（jgb.other_issue）: 現存銘柄で、LSEG の入札の発行日の増加額が財務省の入札結果より大きいとき、その差。
  2006〜2008年の20年債（92〜100回）が該当する。償還済みの同時期の銘柄は補えない。
- 流動性供給 第1〜12回（2006年度, 元はPDF）の銘柄別は入れない。対象はすべて償還済みで LSEG にも無い
  （照合で回の合計の不一致として残る）。LSEG の価格なしの増加は入札のリオープンのこともあるので使わない。
"""

from __future__ import annotations

import argparse
import datetime as dt
import gzip
import json
import logging
import sys
from collections import defaultdict
from pathlib import Path

import psycopg2

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pipeline.jgb import checks, market_amount, store  # noqa: E402
from pipeline.jgb.collect import Dataset, collect  # noqa: E402
from pipeline.jgb.mof_client import MofClient  # noqa: E402
from pipeline.jobs.update_jgb import summarize  # noqa: E402

logger = logging.getLogger(__name__)

LEGACY_TAP_UNTIL = dt.date(2025, 10, 1)


def ric_to_code(ric: str) -> str | None:
    """'JP03780067=' -> '003780067'（現物の利付国債だけ）。"""
    if not (ric.startswith("JP0") and ric.endswith("=") and len(ric) == 11 and ric[6:8] == "00"):
        return None
    return f"{int(ric[2:6]):05d}00{ric[8:10]}"


def legacy_taps(conn, ds: Dataset) -> list[dict]:
    round_by_date = {r["auction_date"]: r["round"] for r in ds.tap_rounds}
    with conn.cursor() as cur:
        cur.execute(
            "SELECT bond_code, auction_date, total_amount FROM public.bond_auction "
            "WHERE auction_type = 'tap' AND auction_date < %s",
            (LEGACY_TAP_UNTIL,),
        )
        out, missing = [], set()
        for code, d, amt in cur.fetchall():
            rnd = round_by_date.get(d)
            if rnd is None:
                missing.add(d)
                continue
            out.append({"round": rnd, "bond_code": code, "amount": float(amt), "source": "legacy"})
    if missing:
        ds.problems.append(f"旧 tap 行の入札日が財務省の流動性供給に無い: {sorted(missing)}")
    return out


def lseg_buybacks(path: Path) -> list[dict]:
    """LSEG の AmountOutstandingHistory の残高の減少から買入消却を作る。"""
    data = json.loads(path.read_text(encoding="utf-8"))
    buybacks: dict[tuple[str, dt.date], float] = defaultdict(float)
    for ric, v in data.items():
        code = ric_to_code(ric)
        if not code:
            continue
        for e in v["hist"]:
            chg = float(e["AmountOutstandingChange"] or 0) / 1e8  # 円 -> 億円
            if chg < 0:
                buybacks[(code, dt.date.fromisoformat(e["EffectiveFromDate"][:10]))] += -chg
    return [{"bond_code": c, "settle_date": d, "amount": round(a, 4), "source": "lseg"} for (c, d), a in buybacks.items()]


def lseg_other_issues(path: Path, ds: Dataset) -> list[dict]:
    """入札の発行日に LSEG の残高が入札結果より多く増えている分を、入札外の発行とする。"""
    data = json.loads(path.read_text(encoding="utf-8"))
    ours: dict[tuple[str, dt.date], float] = defaultdict(float)
    for a in ds.auctions:
        ours[(a["bond_code"], a["issue_date"])] += sum(
            a.get(k) or 0 for k in ("competitive_amount", "fixed_rate_amount", "nonprice1_amount", "nonprice2_amount")
        )
    out = []
    for ric, v in data.items():
        code = ric_to_code(ric)
        for e in v["hist"] if code else []:
            d = dt.date.fromisoformat(e["EffectiveFromDate"][:10])
            diff = float(e["AmountOutstandingChange"] or 0) / 1e8 - ours.get((code, d), 0)
            if (code, d) in ours and diff > 0.5:
                out.append({"bond_code": code, "settle_date": d, "amount": round(diff, 4), "source": "lseg",
                            "note": "LSEG の残高の増加と入札結果の差"})
    return out


def backup(conn, out_dir: Path) -> list[Path]:
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
    paths = []
    with conn.cursor() as cur:
        for name, sql in (
            ("bond_auction", "public.bond_auction"),
            ("bond_market_amount", "public.bond_market_amount"),
            ("boj_holdings_gx", f"(SELECT * FROM public.boj_holdings WHERE {BOJ_GX_WHERE})"),
        ):
            p = out_dir / f"{name}_{stamp}.csv.gz"
            with gzip.open(p, "wt", encoding="utf-8", newline="") as f:
                cur.copy_expert(f"COPY {sql} TO STDOUT WITH CSV HEADER", f)
            paths.append(p)
    return paths


# 日銀保有の取り込みは GX 債の種類コードを 0055/0056 にしていた（JSDA・財務省・jgb は 0057/0058）
BOJ_GX_WHERE = "right(bond_code, 4) IN ('0055', '0056')"


def fix_boj_gx_codes(conn) -> int:
    with conn.cursor() as cur:
        cur.execute(
            f"""UPDATE public.boj_holdings
                   SET bond_code = left(bond_code, 5) || CASE right(bond_code, 4) WHEN '0055' THEN '0057' ELSE '0058' END
                 WHERE {BOJ_GX_WHERE}"""
        )
        return cur.rowcount


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--cache", type=Path, required=True)
    ap.add_argument("--lseg-aoh", type=Path, required=True)
    ap.add_argument("--backup-dir", type=Path, required=True)
    ap.add_argument("--interval", type=float, default=30.0)
    ap.add_argument("--execute", action="store_true", help="Neon に書き込む（無ければ件数を表示するだけ）")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    from core.config import settings

    ds = collect(MofClient(args.cache, interval=args.interval), tap_since=LEGACY_TAP_UNTIL)
    conn = psycopg2.connect(settings.database_url)
    try:
        ds.tap_issues = legacy_taps(conn, ds) + ds.tap_issues
        ds.buybacks = lseg_buybacks(args.lseg_aoh)
        ds.other_issues = lseg_other_issues(args.lseg_aoh, ds)
        known = {b["bond_code"] for b in ds.bonds()}
        unknown = sorted({r["bond_code"] for r in ds.tap_issues + ds.buybacks + ds.shinmado + ds.other_issues} - known)
        if unknown:
            ds.problems.append(f"入札の無い銘柄への流動性供給・買入消却・新窓販: {unknown[:20]} ({len(unknown)})")
            drop = set(unknown)
            ds.tap_issues = [r for r in ds.tap_issues if r["bond_code"] not in drop]
            ds.buybacks = [r for r in ds.buybacks if r["bond_code"] not in drop]
            ds.shinmado = [r for r in ds.shinmado if r["bond_code"] not in drop]
            ds.other_issues = [r for r in ds.other_issues if r["bond_code"] not in drop]
        src = defaultdict(int)
        for r in ds.tap_issues:
            src[r["source"]] += 1
        print(summarize(ds))
        print(f"流動性供給の銘柄別の出どころ: {dict(src)}")
        for r in ds.other_issues:
            print(f"  その他の発行: {r['bond_code']} {r['settle_date']} {r['amount']}")
        with conn.cursor() as cur:
            cur.execute(f"SELECT count(*) FROM public.boj_holdings WHERE {BOJ_GX_WHERE}")
            print(f"日銀保有の GX 債の種類コードを直す行: {cur.fetchone()[0]}")
        if not args.execute:
            print("--execute を付けていないので書き込まない")
            return
        for p in backup(conn, args.backup_dir):
            print(f"バックアップ: {p} ({p.stat().st_size:,} bytes)")
        print("日銀保有の GX 債コード:", fix_boj_gx_codes(conn), "行")
        store.apply_schema(conn)
        print("書き込み:", store.write(conn, ds))
        print("市中残存額:", market_amount.rebuild(conn, dt.date(2000, 1, 1)), "行")
        print("検査:", checks.run(conn, ds))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    main()

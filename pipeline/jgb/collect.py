"""財務省の Excel とページから、jgb スキーマに入れるデータを組み立てる。

方針:
- Excel（月1回更新）が正。Excel にまだ載っていない最近の入札・流動性供給はページから取る。
- 入札のページは Excel の最終日の ``OVERLAP`` 日前から取り、重なった分で Excel と突き合わせる
  （書式の変化でページの読み取りが壊れたら、翌月に必ず気づける）。
- 流動性供給の銘柄ごとの額はページ（resulYYYYMMDDa.htm）にしか無いので、``tap_since`` 以降の全回を取る。
"""

from __future__ import annotations

import datetime as dt
import logging
from dataclasses import dataclass, field
from typing import Any

from pipeline.jgb import excel, html
from pipeline.jgb.codes import bond_code
from pipeline.jgb.mof_client import JGB_XLS, SHINMADO_XLS, TAP_XLS, TB_XLS, BASE_URL, MofClient

logger = logging.getLogger(__name__)

Row = dict[str, Any]
OVERLAP = dt.timedelta(days=45)
# 新窓販の発行日は財務省 Excel に無い。実際は募集月の翌月7〜14日なので、10日とみなす。
SHINMADO_ISSUE_DAY = 10


@dataclass
class Dataset:
    auctions: list[Row] = field(default_factory=list)
    tap_rounds: list[Row] = field(default_factory=list)
    tap_issues: list[Row] = field(default_factory=list)
    shinmado: list[Row] = field(default_factory=list)
    buybacks: list[Row] = field(default_factory=list)
    other_issues: list[Row] = field(default_factory=list)  # 移行時に LSEG から入れるだけ（日次では作らない）
    problems: list[str] = field(default_factory=list)
    # ページと Excel が重なった入札の突き合わせ: (bond_code, auction_date, 項目, ページ, Excel)
    overlap_diffs: list[tuple] = field(default_factory=list)
    excel_auction_last: dt.date | None = None

    def bonds(self) -> list[Row]:
        """入札から銘柄の一覧を作る（初回発行日は最初の入札の発行日）。"""
        out: dict[str, Row] = {}
        for a in sorted(self.auctions, key=lambda r: r["auction_date"]):
            b = out.setdefault(
                a["bond_code"],
                {
                    "bond_code": a["bond_code"],
                    "kind": a["kind"],
                    "series": a["series"],
                    "coupon": a["coupon"],
                    "issue_date": a["issue_date"],
                    "maturity_date": a["maturity_date"],
                },
            )
            if b["maturity_date"] != a["maturity_date"] or (a["coupon"] is not None and b["coupon"] != a["coupon"]):
                self.problems.append(f"{a['bond_code']}: 入札ごとに利率・償還日が違う ({a['auction_date']})")
        return list(out.values())


def _month_iter(start: dt.date, end: dt.date):
    y, m = start.year, start.month
    while (y, m) <= (end.year, end.month):
        yield y, m
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)


def assign_shinmado(rows: list[Row], auctions: list[Row]) -> tuple[list[Row], list[str]]:
    """新窓販の募集月×年限を銘柄に割り当てる: その月にその年限で発行した銘柄。

    2年債は前月末に入札して1日に発行するので、入札月ではなく発行月で見る（LSEG の実績と照合済み）。
    """
    by_month: dict[tuple[str, dt.date], str] = {}
    for a in sorted(auctions, key=lambda r: r["issue_date"]):
        by_month[(a["kind"], a["issue_date"].replace(day=1))] = a["bond_code"]
    out, problems = [], []
    for r in rows:
        code = by_month.get((r["kind"], r["offer_month"]))
        if not code:
            problems.append(f"新窓販 {r['offer_month']:%Y-%m} {r['kind']}: その月の発行が無い")
            continue
        nm = r["offer_month"].replace(day=28) + dt.timedelta(days=4)
        out.append(
            {
                "bond_code": code,
                "offer_month": r["offer_month"],
                "issue_date": nm.replace(day=SHINMADO_ISSUE_DAY),
                "issue_date_estimated": True,
                "amount": r["amount"],
                "source": "mof_excel",
            }
        )
    return out, problems


def collect(
    client: MofClient,
    tap_since: dt.date,
    html_since: dt.date | None = None,
    today: dt.date | None = None,
    known_auctions: list[Row] | None = None,
) -> Dataset:
    """財務省からデータを組み立てる。

    Excel の全期間に加えて、入札・TB は ``html_since`` 以降（None なら Excel の最終日の
    ``OVERLAP`` 日前から）、流動性供給は ``tap_since`` 以降をページから取る。
    ``tap_since`` より前の流動性供給の銘柄別は返さない（DB にあるものを使う）。
    """
    today = today or dt.date.today()
    ds = Dataset()

    # --- Excel ------------------------------------------------------------
    paths = {}
    for url in (JGB_XLS, TB_XLS, TAP_XLS, SHINMADO_XLS):
        raw = client.get(url)
        if raw is None:
            raise RuntimeError(f"Excel が取れない: {url}")
        paths[url] = raw
    tmp = _write_tmp(paths)
    ds.auctions = [dict(r, source="mof_excel") for r in excel.read_auctions(tmp[JGB_XLS])]
    tbills = excel.read_tbills(tmp[TB_XLS])
    for r in tbills:
        r.pop("_total_check", None)
    ds.auctions += [dict(r, source="mof_excel") for r in tbills]
    ds.tap_rounds = [dict(r, source="mof_excel") for r in excel.read_tap_rounds(tmp[TAP_XLS])]
    shin_rows = excel.read_shinmado(tmp[SHINMADO_XLS])

    excel_auction_last = max(r["auction_date"] for r in ds.auctions if r["kind"] != "TB")
    excel_tb_last = max(r["auction_date"] for r in ds.auctions if r["kind"] == "TB")
    tap_by_date = {r["auction_date"]: r for r in ds.tap_rounds}

    # --- ページ -----------------------------------------------------------
    auction_from = html_since or excel_auction_last - OVERLAP
    tb_from = html_since or excel_tb_last - OVERLAP
    html_start = min(auction_from, tb_from, tap_since)
    excel_index = {(r["bond_code"], r["auction_date"]): r for r in ds.auctions}
    prev_month = (today.replace(day=1) - dt.timedelta(days=1)).replace(day=1)
    for y, m in _month_iter(html_start, today):
        cal_url = f"{BASE_URL}/jgbs/auction/calendar/{y % 100:02d}{m:02d}.htm"
        # 当月と前月のカレンダーは結果のリンクが後から増えるので、キャッシュがあっても取り直す
        cal_html = client.get_text(cal_url, refresh=dt.date(y, m, 1) >= prev_month)
        if cal_html is None:
            continue
        for e in html.parse_calendar(cal_html, cal_url, y):
            if e["date"] > today:
                continue
            try:
                if e["category"] == "auction" and e["date"] >= auction_from:
                    _auction_from_html(client, e, ds, excel_index, excel_auction_last)
                elif e["category"] == "tb" and e["date"] >= tb_from:
                    _tb_from_html(client, e, ds, excel_index, excel_tb_last)
                elif e["category"] == "tap" and e["date"] >= tap_since:
                    _tap_from_html(client, e, ds, tap_by_date)
            except Exception as exc:  # 1件の失敗で全体を止めない。problems に残して照合で拾う
                logger.exception("ページの読み取りに失敗: %s", e)
                ds.problems.append(f"{e['date']} {e['category']} {e.get('kind')} {e.get('series')}: {exc}")

    ds.excel_auction_last = excel_auction_last
    # 新窓販の割り当てには DB にある入札も使う（直近の入札は Excel に無く、日次ではページも7日分しか読まない）
    ds.shinmado, p = assign_shinmado(shin_rows, ds.auctions + (known_auctions or []))
    ds.problems += p
    return ds


def _write_tmp(blobs: dict[str, bytes]):
    import tempfile
    from pathlib import Path

    d = Path(tempfile.mkdtemp(prefix="jgb_xls_"))
    out = {}
    for url, raw in blobs.items():
        p = d / url.rsplit("/", 1)[-1]
        p.write_bytes(raw)
        out[url] = p
    return out


_COMPARE = ("competitive_amount", "nonprice1_amount", "nonprice2_amount", "offered_amount", "issue_date")


def _compare_overlap(ds: Dataset, page: Row, xl: Row) -> None:
    for k in _COMPARE:
        a, b = page.get(k), xl.get(k)
        if isinstance(a, float) or isinstance(b, float):
            if abs((a or 0) - (b or 0)) > 0.5:
                ds.overlap_diffs.append((xl["bond_code"], xl["auction_date"], k, a, b))
        elif a != b:
            ds.overlap_diffs.append((xl["bond_code"], xl["auction_date"], k, a, b))


def _auction_from_html(client: MofClient, e: Row, ds: Dataset, excel_index: dict, excel_last: dt.date) -> None:
    res = client.get_text(e["result_url"]) if e["result_url"] else None
    if res is None:
        return  # 結果未公表
    r = html.parse_auction_result(res)
    r["nonprice2_amount"] = None
    if e["result2_url"]:
        p2 = client.get_text(e["result2_url"])
        r["nonprice2_amount"] = html.parse_nonprice2(p2) if p2 else None
        if p2 is None:
            ds.problems.append(f"{e['date']} {e['kind']} {e['series']}: 第Ⅱ非価格の結果が未公表")
    r["planned_amount"] = None
    if e["offer_url"]:
        off = client.get_text(e["offer_url"])
        r["planned_amount"] = html.parse_offer(off) if off else None
    code = bond_code(e["kind"], e["series"])
    row = {
        "bond_code": code,
        "kind": e["kind"],
        "series": e["series"],
        "auction_date": e["date"],
        "fixed_rate_amount": None,
        "source": "mof_html",
        **r,
    }
    row.pop("allotment_ratio_note", None)
    xl = excel_index.get((code, e["date"]))
    if xl is not None:
        _compare_overlap(ds, row, xl)
        return
    if e["date"] <= excel_last:
        ds.problems.append(f"{code} {e['date']}: ページにあって Excel に無い入札")
    if row["competitive_amount"] is None or row["issue_date"] is None:
        ds.problems.append(f"{code} {e['date']}: ページから額・発行日が読めない")
        return
    ds.auctions.append(row)


def _tb_from_html(client: MofClient, e: Row, ds: Dataset, excel_index: dict, excel_last: dt.date) -> None:
    res = client.get_text(e["result_url"]) if e["result_url"] else None
    if res is None:
        return
    r = html.parse_tb_result(res)
    code = bond_code("TB", e["series"])
    row = {"bond_code": code, "kind": "TB", "series": e["series"], "auction_date": e["date"],
           "coupon": None, "method": "price", "planned_amount": None, "fixed_rate_amount": None,
           "nonprice2_amount": None, "source": "mof_html", **r}
    xl = excel_index.get((code, e["date"]))
    if xl is not None:
        _compare_overlap(ds, row, xl)
        return
    if row["competitive_amount"] is None or row["issue_date"] is None:
        ds.problems.append(f"{code} {e['date']}: TB のページから額・発行日が読めない")
        return
    ds.auctions.append(row)


def _tap_from_html(client: MofClient, e: Row, ds: Dataset, tap_by_date: dict) -> None:
    rnd = tap_by_date.get(e["date"])
    if rnd is None:  # Excel にまだ無い回: 結果ページから回の情報を取る
        res = client.get_text(e["result_url"]) if e["result_url"] else None
        if res is None:
            return
        s = html.parse_tap_result(res)
        if s["round"] is None or s["allocated_amount"] is None:
            ds.problems.append(f"流動性供給 {e['date']}: 結果ページが読めない")
            return
        rnd = {"round": s["round"], "auction_date": e["date"], "issue_date": s["issue_date"],
               "zone": e.get("zone"), "planned_amount": None, "target_zone": None, "source": "mof_html",
               **{k: s[k] for k in ("offered_amount", "allocated_amount", "max_spread", "allotment_ratio", "average_spread")}}
        ds.tap_rounds.append(rnd)
        tap_by_date[e["date"]] = rnd
    else:
        rnd["zone"] = e.get("zone")
    detail = client.get_text(e["result2_url"]) if e["result2_url"] else None
    if detail is None:
        ds.problems.append(f"流動性供給 第{rnd['round']}回: 銘柄のページが無い")
        return
    bonds = html.parse_tap_bonds(detail)
    total = sum(b["amount"] for b in bonds)
    if abs(total - rnd["allocated_amount"]) > 0.5:
        ds.problems.append(f"流動性供給 第{rnd['round']}回: 銘柄の合計 {total} ≠ 募入決定額 {rnd['allocated_amount']}")
    for b in bonds:
        ds.tap_issues.append({"round": rnd["round"], "bond_code": bond_code(b["kind"], b["series"]),
                              "amount": b["amount"], "source": "mof_html"})

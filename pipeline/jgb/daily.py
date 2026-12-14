"""日次更新で取る分を組み立てる: 直近のウィンドウのうち、DB にまだ無いものだけ。

- 入札・TB・流動性供給: 入札日が直近 ``WINDOW_DAYS`` 日の回のうち DB に無い回だけ、結果のページを取る。
  発行額が確定するページが全部出るまでは入れない（仮入れはしない。翌日またウィンドウ内で見る）。
    利付国債: 結果（競争・第Ⅰ非価格）と第Ⅱ非価格の2ページ。GX 債は第Ⅱ非価格が無いので1ページ
    TB: 結果の1ページ
    流動性供給: 回の結果（募入額・発行日）と銘柄別の2ページ。銘柄の合計が募入額と合うものだけ入れる
- 新窓販: 財務省 Excel（月1回更新）のうち、募集月が直近 ``SHINMADO_MONTHS`` か月で DB に無いもの。
- 既にある行は読み直さない・書き換えない（過去の値は確定している前提）。
"""

from __future__ import annotations

import datetime as dt
import logging
import tempfile
from dataclasses import dataclass, field
from pathlib import Path

from pipeline.jgb import excel, html
from pipeline.jgb.codes import bond_code
from pipeline.jgb.collect import Dataset, Row, assign_shinmado
from pipeline.jgb.mof_client import BASE_URL, SHINMADO_XLS, MofClient

logger = logging.getLogger(__name__)

WINDOW_DAYS = 14
SHINMADO_MONTHS = 3
# 第Ⅱ非価格競争入札がある年限（GX 債には無い）
NONPRICE2_KINDS = {"2Y", "5Y", "10Y", "20Y", "30Y", "40Y"}


@dataclass
class Have:
    """DB に既にあるもの（ウィンドウ内の判定に使う）。"""

    auctions: set[tuple[str, dt.date]] = field(default_factory=set)  # (bond_code, auction_date)
    tap_dates: set[dt.date] = field(default_factory=set)  # 銘柄別まで入っている流動性供給の入札日
    shinmado: set[tuple[str, dt.date]] = field(default_factory=set)  # (kind, offer_month)
    issues: list[Row] = field(default_factory=list)  # 新窓販の割り当て用: bond_code, kind, issue_date


def collect_new(client: MofClient, have: Have, today: dt.date) -> Dataset:
    ds = Dataset()
    start = today - dt.timedelta(days=WINDOW_DAYS)
    for y, m in _months(start, today):
        cal_url = f"{BASE_URL}/jgbs/auction/calendar/{y % 100:02d}{m:02d}.htm"
        cal = client.get_text(cal_url, refresh=True)  # 結果のリンクは後から増える
        if cal is None:
            continue
        for e in html.parse_calendar(cal, cal_url, y):
            if not (start <= e["date"] <= today):
                continue
            try:
                if e["category"] == "auction":
                    _auction(client, e, have, ds)
                elif e["category"] == "tb":
                    _tbill(client, e, have, ds)
                elif e["category"] == "tap":
                    _tap(client, e, have, ds)
            except Exception as exc:  # 1件の失敗で全体を止めない。翌日もウィンドウ内なら取り直す
                logger.exception("ページの読み取りに失敗: %s", e)
                ds.problems.append(f"{e['date']} {e['category']} {e.get('kind')} {e.get('series')}: {exc}")
    _shinmado(client, have, ds, today)
    return ds


def _months(start: dt.date, end: dt.date):
    y, m = start.year, start.month
    while (y, m) <= (end.year, end.month):
        yield y, m
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)


def _auction(client: MofClient, e: Row, have: Have, ds: Dataset) -> None:
    code = bond_code(e["kind"], e["series"])
    if (code, e["date"]) in have.auctions:
        return
    needs_np2 = e["kind"] in NONPRICE2_KINDS
    if not e["result_url"] or (needs_np2 and not e["result2_url"]):
        return  # 結果（第Ⅱ非価格を含む）がまだカレンダーに載っていない
    res = client.get_text(e["result_url"])
    if res is None:
        return
    np2_page = client.get_text(e["result2_url"]) if needs_np2 else None
    if needs_np2 and np2_page is None:
        return
    r = html.parse_auction_result(res)
    r.pop("allotment_ratio_note", None)
    r["nonprice2_amount"] = html.parse_nonprice2(np2_page) if needs_np2 else None
    if needs_np2 and r["nonprice2_amount"] is None:
        ds.problems.append(f"{code} {e['date']}: 第Ⅱ非価格のページが読めない")
        return
    if r["competitive_amount"] is None or r["issue_date"] is None or r["maturity_date"] is None:
        ds.problems.append(f"{code} {e['date']}: 結果のページから額・発行日・償還日が読めない")
        return
    ds.auctions.append({"bond_code": code, "kind": e["kind"], "series": e["series"], "auction_date": e["date"],
                        "planned_amount": None, "fixed_rate_amount": None, "source": "mof_html", **r})


def _tbill(client: MofClient, e: Row, have: Have, ds: Dataset) -> None:
    code = bond_code("TB", e["series"])
    if (code, e["date"]) in have.auctions or not e["result_url"]:
        return
    res = client.get_text(e["result_url"])
    if res is None:
        return
    r = html.parse_tb_result(res)
    r.pop("allotment_ratio_note", None)
    if r["competitive_amount"] is None or r["issue_date"] is None or r["maturity_date"] is None:
        ds.problems.append(f"{code} {e['date']}: TB の結果のページから額・発行日・償還日が読めない")
        return
    ds.auctions.append({"bond_code": code, "kind": "TB", "series": e["series"], "auction_date": e["date"],
                        "method": "price", "planned_amount": None, "fixed_rate_amount": None,
                        "nonprice2_amount": None, "source": "mof_html", **r})


def _tap(client: MofClient, e: Row, have: Have, ds: Dataset) -> None:
    if e["date"] in have.tap_dates or not e["result_url"] or not e["result2_url"]:
        return
    res = client.get_text(e["result_url"])
    detail = client.get_text(e["result2_url"]) if res is not None else None
    if res is None or detail is None:
        return
    s = html.parse_tap_result(res)
    bonds = html.parse_tap_bonds(detail)
    if s["round"] is None or s["allocated_amount"] is None or s["issue_date"] is None:
        ds.problems.append(f"流動性供給 {e['date']}: 結果のページが読めない")
        return
    total = sum(b["amount"] for b in bonds)
    if abs(total - s["allocated_amount"]) > 0.5:
        ds.problems.append(f"流動性供給 第{s['round']}回: 銘柄の合計 {total} ≠ 募入決定額 {s['allocated_amount']}")
        return
    ds.tap_rounds.append({"round": s["round"], "auction_date": e["date"], "issue_date": s["issue_date"],
                          "zone": e.get("zone"), "planned_amount": None, "source": "mof_html",
                          **{k: s[k] for k in ("offered_amount", "allocated_amount", "max_spread",
                                               "average_spread", "allotment_ratio")}})
    ds.tap_issues += [{"round": s["round"], "bond_code": bond_code(b["kind"], b["series"]),
                       "amount": b["amount"], "source": "mof_html"} for b in bonds]


def _shinmado(client: MofClient, have: Have, ds: Dataset, today: dt.date) -> None:
    first = today.replace(day=1)
    for _ in range(SHINMADO_MONTHS - 1):
        first = (first - dt.timedelta(days=1)).replace(day=1)
    raw = client.get(SHINMADO_XLS, refresh=True)
    if raw is None:
        ds.problems.append("新窓販の Excel が取れない")
        return
    with tempfile.TemporaryDirectory() as d:
        p = Path(d) / "shinmado_suii.xls"
        p.write_bytes(raw)
        rows = excel.read_shinmado(p)
    new = [r for r in rows if r["offer_month"] >= first and (r["kind"], r["offer_month"]) not in have.shinmado]
    if not new:
        return
    ds.shinmado, problems = assign_shinmado(new, have.issues + ds.auctions)
    ds.problems += problems

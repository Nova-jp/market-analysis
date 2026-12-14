"""財務省「国債関連資料」の Excel を読む。

金額はすべて億円（額面）。列はシートごとに並びが違うので、見出しの文字で引く。
"""

from __future__ import annotations

import datetime as dt
import re
from pathlib import Path
from typing import Any

import xlrd

from pipeline.jgb.codes import EXCEL_SHEET_KIND, YIELD_AUCTION_KINDS, bond_code

Row = dict[str, Any]


def _date(v: Any, book: xlrd.Book) -> dt.date | None:
    if isinstance(v, float) and v > 0:
        return dt.date(*xlrd.xldate_as_tuple(v, book.datemode)[:3])
    return None


def _num(v: Any) -> float | None:
    return float(v) if isinstance(v, float) else None


def _header_index(sheet: xlrd.sheet.Sheet, row: int) -> dict[str, int]:
    idx: dict[str, int] = {}
    for i, h in enumerate(sheet.row_values(row)):
        key = re.sub(r"\s", "", str(h))
        if key and key not in idx:
            idx[key] = i
    return idx


# ---------------------------------------------------------------------------
# jgb_historical_data.xls（利付国債の入札）
# ---------------------------------------------------------------------------

_AUCTION_COLS = {
    "planned_amount": "発行予定額",
    "offered_amount": "応募額",
    "competitive_amount": "落札・割当額",
    "average_price": "平均価格",
    "average_yield": "平均利回",
    "lowest_price": "最低価格",
    "highest_yield": "最高利回",
    "fixed_rate_amount": "定率/非競争",
    "nonprice1_amount": "第Ⅰ非価格競争",
    "nonprice2_amount": "第Ⅱ非価格競争",
}


def read_auctions(path: Path) -> list[Row]:
    """利付国債（2/4/5/6/10/20/30/40年・GX）の入札を全回返す。"""
    book = xlrd.open_workbook(str(path))
    out: list[Row] = []
    for sheet in book.sheets():
        kind = EXCEL_SHEET_KIND.get(sheet.name.strip())
        if not kind:
            continue
        h = _header_index(sheet, 2)
        for r in range(5, sheet.nrows):
            v = sheet.row_values(r)
            series, adate = v[h["回号"]], _date(v[h["入札日"]], book)
            if not isinstance(series, float) or adate is None:
                continue
            row: Row = {
                "bond_code": bond_code(kind, int(series)),
                "kind": kind,
                "series": int(series),
                "auction_date": adate,
                "issue_date": _date(v[h["発行日"]], book),
                "maturity_date": _date(v[h["償還日"]], book),
                "coupon": _num(v[h["表面利率"]]),
                "method": "yield" if kind in YIELD_AUCTION_KINDS else "price",
            }
            for col, label in _AUCTION_COLS.items():
                row[col] = _num(v[h[label]]) if label in h else None
            out.append(row)
    return out


# ---------------------------------------------------------------------------
# fb_historical_data.xls（国庫短期証券）
# ---------------------------------------------------------------------------


def read_tbills(path: Path) -> list[Row]:
    """国庫短期証券（2009年2月の第1回以降の通し番号）の入札を返す。

    それより前の政府短期証券（FB）・旧短期国債は番号が別系統で、全て償還済みなので読まない。
    """
    book = xlrd.open_workbook(str(path))
    out: list[Row] = []
    for sheet in book.sheets():
        title = str(sheet.cell_value(0, 0))
        if "国庫短期証券" not in title:
            continue
        top, sub = _header_index(sheet, 2), _header_index(sheet, 3)
        c_comp, c_np1 = sub.get("募入額(A)"), sub.get("競争(B)", top.get("第Ⅰ非価格"))
        for r in range(5, sheet.nrows):
            v = sheet.row_values(r)
            series, adate = v[top["回号"]], _date(v[top["入札日"]], book)
            if not isinstance(series, float) or adate is None:
                continue
            out.append(
                {
                    "bond_code": bond_code("TB", int(series)),
                    "kind": "TB",
                    "series": int(series),
                    "auction_date": adate,
                    "issue_date": _date(v[top["発行日"]], book),
                    "maturity_date": _date(v[top["償還日"]], book),
                    "coupon": None,
                    "method": "price",
                    "planned_amount": None,
                    "offered_amount": _num(v[sub["応募額"]]),
                    "competitive_amount": _num(v[c_comp]) if c_comp is not None else None,
                    "average_price": _num(v[sub["平均価格"]]),
                    "average_yield": _num(v[sub["平均利回"]]),
                    "lowest_price": _num(v[sub["最低価格"]]),
                    "highest_yield": _num(v[sub["最高利回"]]),
                    "fixed_rate_amount": None,
                    "nonprice1_amount": _num(v[c_np1]) if c_np1 is not None else None,
                    "nonprice2_amount": None,
                    "_total_check": _num(v[top["募入決定額"]]),
                }
            )
    return out


# ---------------------------------------------------------------------------
# ryudousei_historical_data.xls（流動性供給入札：回ごとの合計）
# ---------------------------------------------------------------------------


def read_tap_rounds(path: Path) -> list[Row]:
    book = xlrd.open_workbook(str(path), formatting_info=True)
    sheet = book.sheet_by_index(0)
    links = {(hl.frowx, hl.fcolx): hl.url_or_path for hl in sheet.hyperlink_list}
    h = {k.replace("\n", ""): i for k, i in _header_index(sheet, 1).items()}
    out: list[Row] = []
    for r in range(3, sheet.nrows):
        v = sheet.row_values(r)
        m = re.search(r"(\d+)", str(v[0]))
        adate = _date(v[h["入札日"]], book)
        if not m or adate is None:
            continue
        out.append(
            {
                "round": int(m.group(1)),
                "auction_date": adate,
                "issue_date": _date(v[h["発行日"]], book),
                "target_zone": None,
                "planned_amount": _num(v[h["発行予定額"]]),
                "offered_amount": _num(v[h["応募額"]]),
                "allocated_amount": _num(v[h["募入決定額"]]),
                "max_spread": _num(v[h["募入最大利回格差"]]),
                "allotment_ratio": _num(v[h["案分比率"]]),
                "average_spread": _num(v[h["募入平均利回格差"]]),
                "detail_url": links.get((r, h["追加発行銘柄"])),
            }
        )
    return out


# ---------------------------------------------------------------------------
# shinmado_suii.xls（新型窓口販売方式：募集月×年限の発行額）
# ---------------------------------------------------------------------------

_ERA = {"平成": 1988, "令和": 2018}


_MONTH_TOKEN = re.compile(r"(?:(平成|令和)(\d+|元)年)?(\d+)月")


def read_shinmado(path: Path) -> list[Row]:
    """募集月×年限の新窓販発行額を返す（銘柄の割り当ては呼び出し側で行う）。

    表は左右2ブロック（〜2015年12月 / 2016年1月〜）。年は変わり目にしか書かれず、
    「平成28年2月～平成29年1月について…募集を中止した。」のような注記行もあるので、
    出てきた年月を順に追って、月が戻ったら年を1つ進める。
    """
    book = xlrd.open_workbook(str(path))
    sheet = book.sheet_by_index(0)
    head = [re.sub(r"\s", "", str(x)) for x in sheet.row_values(4)]
    out: list[Row] = []
    for label_col in [i for i, x in enumerate(head) if x == "募集年月"]:
        cols = {
            kind: head.index(name, label_col)
            for kind, name in (("2Y", "２年債"), ("5Y", "５年債"), ("10Y", "１０年債"))
        }
        year = month = 0
        for r in range(6, sheet.nrows):
            label = str(sheet.cell_value(r, label_col)).strip()
            if "年度" in label or label.startswith("(注)"):
                break
            tokens = _MONTH_TOKEN.findall(label)
            for era, ey, m in tokens:
                m = int(m)
                if era:
                    year = _ERA[era] + (1 if ey == "元" else int(ey))
                elif m <= month:
                    year += 1
                month = m
            if not (len(tokens) == 1 and _MONTH_TOKEN.fullmatch(label)):
                continue  # 注記行
            for kind, c in cols.items():
                amt = _num(sheet.cell_value(r, c))
                if amt:
                    out.append({"kind": kind, "offer_month": dt.date(year, month, 1), "amount": amt})
    return out

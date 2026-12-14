"""財務省の入札関連ページ（HTML）を読む。

ページは「見出し → 値」の並びなので、本文を文字の断片の列にして、見出しの次の値を取る。
正規表現で HTML の構造を追う方式は、年限ごとの書式の違いで壊れやすいので使わない。
金額は億円（額面）。
"""

from __future__ import annotations

import datetime as dt
import re
import unicodedata
from typing import Any
from urllib.parse import urljoin

from bs4 import BeautifulSoup

from pipeline.jgb.codes import AUCTION_NAME_KIND, SHORT_NAME_KIND

Row = dict[str, Any]

_ERA = {"平成": 1988, "令和": 2018}


def tokens(html: str) -> list[str]:
    """本文の文字の断片を順に返す（番号 "(1)" "6．" は落とし、全角英数は半角にする）。"""
    soup = BeautifulSoup(html, "html.parser")
    for tag in soup(["script", "style", "header", "footer", "nav"]):
        tag.decompose()
    out = []
    for t in soup.get_text("\n").split("\n"):
        t = unicodedata.normalize("NFKC", t).strip()
        t = re.sub(r"^\(\d+\)\s*|^\d+\.\s*$", "", t).strip()
        if t:
            out.append(t)
    return out


def parse_oku(text: str) -> float | None:
    """'1兆9,140億円' '3兆5,141億6,000万円' -> 億円。"""
    s = text.replace(",", "")
    m = re.search(r"(?:(\d+)兆)?(?:(\d+)億)?(?:(\d+)万)?円", s)
    if not m or not any(m.groups()):
        return None
    cho, oku, man = (int(g) if g else 0 for g in m.groups())
    return cho * 10000 + oku + man / 10000


def parse_price(text: str) -> float | None:
    """'100円20銭' '99円99銭4厘5毛' -> 円。"""
    m = re.search(r"(\d+)円(\d+)銭(?:(\d+)厘)?(?:(\d+)毛)?", text)
    if not m:
        return None
    yen, sen, rin, mo = (int(g) if g else 0 for g in m.groups())
    return round(yen + sen / 100 + rin / 1000 + mo / 10000, 4)


def parse_pct(text: str) -> float | None:
    m = re.search(r"(-?\d+(?:\.\d+)?)(?:%|パーセント)", text)
    return float(m.group(1)) if m else None


def parse_jdate(text: str) -> dt.date | None:
    m = re.search(r"(平成|令和)(\d+|元)年(\d+)月(\d+)日", text)
    if not m:
        return None
    y = _ERA[m.group(1)] + (1 if m.group(2) == "元" else int(m.group(2)))
    return dt.date(y, int(m.group(3)), int(m.group(4)))


def _after(tok: list[str], label: str, start: int = 0, parse=None, within: int = 4) -> Any:
    """``label`` と一致する断片の後ろ ``within`` 個のうち、``parse`` が値を返す最初のもの。"""
    for i in range(start, len(tok)):
        if tok[i] == label:
            for t in tok[i + 1 : i + 1 + within]:
                v = parse(t) if parse else t
                if v is not None:
                    return v
            return None
    return None


def _index(tok: list[str], pred) -> int:
    for i, t in enumerate(tok):
        if pred(t):
            return i
    return -1


# ---------------------------------------------------------------------------
# 入札カレンダー（/jgbs/auction/calendar/YYMM.htm）
# ---------------------------------------------------------------------------


def parse_calendar(html: str, base_url: str, year: int) -> list[Row]:
    """月の入札カレンダーから、利付国債・流動性供給・国庫短期証券の行を返す。

    返す行: {date, category('auction'|'tap'|'tb'), kind, series, offer_url, result_url, result2_url}
    result2_url は第Ⅱ非価格（利付国債）／追加発行銘柄（流動性供給）のページ。
    """
    soup = BeautifulSoup(html, "html.parser")
    out: list[Row] = []
    for tr in soup.find_all("tr"):
        cells = tr.find_all(["td", "th"])
        if len(cells) < 3:
            continue
        head = unicodedata.normalize("NFKC", cells[0].get_text(strip=True))
        name = unicodedata.normalize("NFKC", cells[1].get_text(strip=True))
        m = re.match(r"(\d+)月(\d+)日", head)
        if not m:
            continue
        date = dt.date(year, int(m.group(1)), int(m.group(2)))
        hrefs = [urljoin(base_url, a["href"].strip()) for a in tr.find_all("a", href=True)]
        offer = next((h for h in hrefs if re.search(r"/offer\d{8}\.htm$", h)), None)
        res = next((h for h in hrefs if re.search(r"/resul\d{8}\.htm$", h)), None)
        res2 = next((h for h in hrefs if re.search(r"/resul\d{8}a\.htm$", h)), None)
        row: Row = {"date": date, "offer_url": offer, "result_url": res, "result2_url": res2}
        if name.startswith("流動性供給入札"):
            row.update(category="tap", kind=None, series=None, zone=name)
        elif name.startswith("国庫短期証券"):
            s = re.search(r"\(第(\d+)回\)", name)
            row.update(category="tb", kind="TB", series=int(s.group(1)) if s else None)
        else:
            s = re.match(r"(.+?)\s*\(第(\d+)回\)", name)
            kind = AUCTION_NAME_KIND.get(s.group(1)) if s else None
            if not kind:
                continue  # 物価連動・借入金など対象外
            row.update(category="auction", kind=kind, series=int(s.group(2)))
        out.append(row)
    return out


# ---------------------------------------------------------------------------
# 利付国債の入札結果
# ---------------------------------------------------------------------------


def parse_auction_result(html: str) -> Row:
    """入札結果ページ（resulYYYYMMDD.htm）。価格競争・利回り競争の両方に対応。"""
    tok = tokens(html)
    r: Row = {
        "coupon": _after(tok, "表面利率", parse=parse_pct),
        "issue_date": _after(tok, "発行日", parse=parse_jdate),
        "maturity_date": _after(tok, "償還期限", parse=parse_jdate),
    }
    comp = _index(tok, lambda t: t == "価格競争入札について")
    # 冒頭の「…第Ⅰ非価格競争入札について、下記のように…」と区別するため、見出しの断片で探す
    # （NFKC で "Ⅰ" は "I" になる）
    np1 = _index(tok, lambda t: t.endswith("第I非価格競争入札について"))
    if comp >= 0:  # 価格競争（2/5/10/20/30年）
        r.update(
            method="price",
            offered_amount=_after(tok, "応募額", comp, parse_oku),
            competitive_amount=_after(tok, "募入決定額", comp, parse_oku),
            lowest_price=_after(tok, "募入最低価格", comp, parse_price),
            highest_yield=_after(tok, "(募入最高利回り)", comp, parse_pct),
            allotment_ratio=_allotment_ratio(tok, comp),
            average_price=_after(tok, "募入平均価格", comp, parse_price),
            average_yield=_after(tok, "(募入平均利回り)", comp, parse_pct),
            nonprice1_amount=_after(tok, "募入決定額", np1, parse_oku) if np1 >= 0 else None,
        )
    else:  # 利回り競争（40年・GX）
        r.update(
            method="yield",
            offered_amount=_after(tok, "応募額", parse=parse_oku),
            competitive_amount=_after(tok, "募入決定額", parse=parse_oku),
            highest_yield=_after(tok, "応募者利回り", parse=parse_pct),
            lowest_price=_after(tok, "発行価格", parse=parse_price),
            allotment_ratio=_after(tok, "おける案分比率", parse=parse_pct),
            average_price=None,
            average_yield=None,
            nonprice1_amount=None,
        )
    return r


def _allotment_ratio(tok: list[str], start: int) -> float | None:
    # 「募入最低価格に / おける案分比率 / 64.9%」と「募入最低価格に / 4.5% / おける案分比率」（TB）の両方がある
    v = _after(tok, "募入最低価格に", start, parse_pct, within=1)
    return v if v is not None else _after(tok, "おける案分比率", start, parse_pct, within=1)


def parse_tb_result(html: str) -> Row:
    """国庫短期証券の入札結果（tbill_nyusatsu/resulYYYYMMDD.htm）。書式は利付国債の価格競争と同じ。"""
    r = parse_auction_result(html)
    r["coupon"] = None
    return r


def parse_nonprice2(html: str) -> float | None:
    """第Ⅱ非価格競争入札の結果ページ（resulYYYYMMDDa.htm）。応募なしは 0。"""
    tok = tokens(html)
    if any("応募はありませんでした" in t for t in tok):
        return 0.0
    return _after(tok, "募入決定額", parse=parse_oku)


def parse_offer(html: str) -> float | None:
    """入札発行のお知らせ（offerYYYYMMDD.htm）から発行予定額。"""
    for t in tokens(html):
        m = re.search(r"額面金額で((?:\d+兆)?[\d,]*億)円程度", t)
        if m:
            return parse_oku(m.group(1) + "円")
    return None


# ---------------------------------------------------------------------------
# 流動性供給入札
# ---------------------------------------------------------------------------


def parse_tap_bonds(html: str) -> list[Row]:
    """追加発行した国債の銘柄（resulYYYYMMDDa.htm）: [{kind, series, amount}]。"""
    tok = tokens(html)
    start = _index(tok, lambda t: t.startswith("発行額"))
    out: list[Row] = []
    i = start + 1
    while 0 < i and i + 2 < len(tok):
        kind = SHORT_NAME_KIND.get(tok[i])
        if not kind:
            if out:
                break
            i += 1
            continue
        series, amount = tok[i + 1], tok[i + 2].replace(",", "")
        if not (series.isdigit() and re.fullmatch(r"\d+(\.\d+)?", amount)):
            break
        out.append({"kind": kind, "series": int(series), "amount": float(amount)})
        i += 3
    return out


def parse_tap_result(html: str) -> Row:
    """流動性供給入札の結果（resulYYYYMMDD.htm）: 回ごとの合計。"""
    tok = tokens(html)
    title = next((t for t in tok if re.search(r"流動性供給(?:入札)?\s*\(第\d+回\)", t)), "")
    m = re.search(r"第(\d+)回", title)
    return {
        "round": int(m.group(1)) if m else None,
        "issue_date": _after(tok, "発行日", parse=parse_jdate),
        "offered_amount": _after(tok, "応募額", parse=parse_oku),
        "allocated_amount": _after(tok, "募入決定額", parse=parse_oku),
        "max_spread": _after(tok, "募入最大利回格差", parse=parse_pct),
        "allotment_ratio": _after(tok, "募入最大利回格差に係る案分比率", parse=parse_pct),
        "average_spread": _after(tok, "募入平均利回格差", parse=parse_pct),
    }

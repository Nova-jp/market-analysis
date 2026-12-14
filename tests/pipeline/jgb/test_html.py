"""財務省ページの読み取り（pipeline.jgb.html）。見本は 2026年11月の実際のページ。"""

import datetime as dt
from pathlib import Path

import pytest

from pipeline.jgb import html

FIX = Path(__file__).parent / "fixtures"


def page(name: str) -> str:
    return (FIX / name).read_text(encoding="utf-8")


@pytest.mark.parametrize(
    "text,expected",
    [("1兆9,140億円", 19140), ("5,258億円", 5258), ("3兆5,141億6,000万円", 35141.6), ("282億円", 282), ("なし", None)],
)
def test_parse_oku(text, expected):
    assert html.parse_oku(text) == expected


@pytest.mark.parametrize(
    "text,expected",
    [("100円20銭", 100.2), ("額面金額100円につき94円35銭", 94.35), ("99円99銭4厘5毛", 99.9945)],
)
def test_parse_price(text, expected):
    assert html.parse_price(text) == expected


def test_parse_pct_and_date():
    assert html.parse_pct("年3.8パーセント") == 3.8
    assert html.parse_pct("(3.782%)") == 3.782
    assert html.parse_jdate("令和8年11月19日") == dt.date(2026, 11, 19)
    assert html.parse_jdate("平成元年4月1日") == dt.date(1989, 4, 1)


def test_calendar():
    rows = html.parse_calendar(page("calendar_2611.htm"), "https://www.mof.go.jp/jgbs/auction/calendar/2611.htm", 2026)
    auctions = [(r["date"], r["kind"], r["series"]) for r in rows if r["category"] == "auction"]
    assert auctions == [
        (dt.date(2026, 11, 2), "GX5Y", 6),
        (dt.date(2026, 11, 5), "10Y", 384),
        (dt.date(2026, 11, 10), "30Y", 92),
        (dt.date(2026, 11, 12), "5Y", 189),
        (dt.date(2026, 11, 18), "20Y", 198),
        (dt.date(2026, 11, 25), "40Y", 19),
        (dt.date(2026, 11, 30), "2Y", 491),
    ]
    taps = [r for r in rows if r["category"] == "tap"]
    assert [r["date"] for r in taps] == [dt.date(2026, 11, 20), dt.date(2026, 11, 27)]
    assert taps[1]["result2_url"].endswith("/nyusatsu/resul20261127a.htm")
    assert sum(r["category"] == "tb" for r in rows) == 6  # 物価連動（10年物価連動）と借入金は含めない


def test_price_auction_takes_nonprice1_from_its_section():
    # 冒頭の「…第Ⅰ非価格競争入札について、下記のように…」の文と取り違えないこと（旧コードの誤り）
    r = html.parse_auction_result(page("resul20261118.htm"))
    assert r["method"] == "price"
    assert r["coupon"] == 3.8
    assert r["issue_date"] == dt.date(2026, 11, 19)
    assert r["maturity_date"] == dt.date(2046, 9, 20)
    assert r["offered_amount"] == 19140
    assert r["competitive_amount"] == 5258
    assert r["nonprice1_amount"] == 1738
    assert (r["lowest_price"], r["highest_yield"]) == (100.2, 3.782)
    assert (r["average_price"], r["average_yield"]) == (100.49, 3.756)
    assert r["allotment_ratio"] == 64.9193


def test_yield_auction():
    r = html.parse_auction_result(page("resul20261125.htm"))  # 40年
    assert r["method"] == "yield"
    assert r["competitive_amount"] == 2996
    assert r["nonprice1_amount"] is None
    assert (r["lowest_price"], r["highest_yield"]) == (94.35, 4.09)
    gx = html.parse_auction_result(page("resul20261102.htm"))  # GX5年
    assert (gx["method"], gx["competitive_amount"], gx["coupon"]) == ("yield", 2498, 2.2)


def test_nonprice2():
    assert html.parse_nonprice2(page("resul20261118a.htm")) == 0  # 応募なし
    assert html.parse_nonprice2(page("resul20261125a.htm")) == 282


def test_tap_bonds():
    bonds = html.parse_tap_bonds(page("resul20261127a.htm"))
    assert bonds[0] == {"kind": "10Y", "series": 365, "amount": 637.0}
    assert bonds[-1] == {"kind": "30Y", "series": 27, "amount": 100.0}
    assert len(bonds) == 13


def test_tbill():
    r = html.parse_tb_result(page("tbill_resul20260916.htm"))  # 第1407回（1年）
    assert r["coupon"] is None
    assert (r["issue_date"], r["maturity_date"]) == (dt.date(2026, 9, 24), dt.date(2027, 9, 21))
    assert (r["offered_amount"], r["competitive_amount"], r["nonprice1_amount"]) == (91714.6, 19168.9, 5831)
    assert (r["lowest_price"], r["highest_yield"]) == (98.449, 1.5884)
    assert r["allotment_ratio"] == 4.5263  # 見出しの途中に値がある書式
    assert (r["average_price"], r["average_yield"]) == (98.462, 1.5749)

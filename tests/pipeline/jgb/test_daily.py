"""日次更新の組み立て（pipeline.jgb.daily）。財務省には出ず、見本のページを返す偽のクライアントで試す。"""

import datetime as dt
from pathlib import Path

from pipeline.jgb.daily import Have, collect_new

FIX = Path(__file__).parent / "fixtures"
CAL = "https://www.mof.go.jp/jgbs/auction/calendar/"
PAGES = {
    CAL + "2611.htm": "calendar_2611.htm",
    CAL + "nyusatsu/resul20261118.htm": "resul20261118.htm",
    CAL + "nyusatsu/resul20261118a.htm": "resul20261118a.htm",
    CAL + "nyusatsu/resul20261125.htm": "resul20261125.htm",
    CAL + "nyusatsu/resul20261125a.htm": "resul20261125a.htm",
    CAL + "nyusatsu/resul20261127.htm": "resul20261127.htm",
    CAL + "nyusatsu/resul20261127a.htm": "resul20261127a.htm",
    CAL + "tbill/tbill_nyusatsu/resul20261127.htm": "tbill_resul20261127.htm",
}
TODAY = dt.date(2026, 11, 28)  # ウィンドウは 11-14〜11-28


class FakeClient:
    def __init__(self, missing=()):
        self.requested: list[str] = []
        self.missing = set(missing)

    def get(self, url, refresh=False):
        self.requested.append(url)
        name = PAGES.get(url)
        return None if name is None or url in self.missing else (FIX / name).read_bytes()

    def get_text(self, url, refresh=False):
        raw = self.get(url, refresh)
        return None if raw is None else raw.decode("utf-8")


def test_takes_only_what_is_published_and_complete():
    ds = collect_new(FakeClient(), Have(), TODAY)
    got = {(a["kind"], a["series"]): a for a in ds.auctions}
    # 20年198回: 第Ⅰ非価格を本文冒頭の文と取り違えない・第Ⅱ非価格は応募なし（0）
    assert (got["20Y", 198]["competitive_amount"], got["20Y", 198]["nonprice1_amount"],
            got["20Y", 198]["nonprice2_amount"]) == (5258, 1738, 0)
    assert (got["40Y", 19]["competitive_amount"], got["40Y", 19]["nonprice2_amount"]) == (2996, 282)
    assert got["TB", 1422]["issue_date"] is not None
    # 見本の無い回（ページ未公表と同じ扱い）は入れない
    assert ("TB", 1420) not in got and ("TB", 1421) not in got
    assert [r["round"] for r in ds.tap_rounds] == [466]
    assert ds.tap_rounds[0]["allocated_amount"] == sum(i["amount"] for i in ds.tap_issues) == 4991
    assert ds.problems == ["新窓販の Excel が取れない"]


def test_waits_until_nonprice2_is_published():
    ds = collect_new(FakeClient(missing={CAL + "nyusatsu/resul20261118a.htm"}), Have(), TODAY)
    assert ("20Y", 198) not in {(a["kind"], a["series"]) for a in ds.auctions}


def test_does_not_fetch_what_db_already_has():
    have = Have(auctions={("001980069", dt.date(2026, 11, 18)), ("000190054", dt.date(2026, 11, 25))},
                tap_dates={dt.date(2026, 11, 27)})
    client = FakeClient()
    ds = collect_new(client, have, TODAY)
    assert {(a["kind"], a["series"]) for a in ds.auctions} == {("TB", 1422)}
    assert not ds.tap_rounds
    skipped = {CAL + "nyusatsu/" + f for f in ("resul20261118.htm", "resul20261118a.htm", "resul20261125.htm",
                                                "resul20261125a.htm", "resul20261127.htm", "resul20261127a.htm")}
    assert not skipped & set(client.requested)

"""データの組み立て（pipeline.jgb.collect）。"""

import datetime as dt

from pipeline.jgb.collect import Dataset, assign_shinmado


def auction(kind, series, d, code=None):
    return {"bond_code": code or f"{series:05d}00{'67' if kind == '10Y' else '42'}", "kind": kind,
            "series": series, "auction_date": d, "issue_date": d + dt.timedelta(days=1),
            "maturity_date": dt.date(2036, 3, 20), "coupon": 1.0}


def test_shinmado_goes_to_the_bond_auctioned_in_the_offer_month():
    # 10年378回は2025年4月の新発・5月6月のリオープン、379回は7月の新発
    auctions = [auction("10Y", 378, dt.date(2025, 4, 2)), auction("10Y", 378, dt.date(2025, 5, 8)),
                auction("10Y", 378, dt.date(2025, 6, 3)), auction("10Y", 379, dt.date(2025, 7, 1))]
    rows = [{"kind": "10Y", "offer_month": dt.date(2025, m, 1), "amount": 10.0} for m in (4, 5, 6, 7, 8)]
    out, problems = assign_shinmado(rows, auctions)
    assert [(r["bond_code"], r["issue_date"]) for r in out] == [
        ("003780067", dt.date(2025, 5, 10)),
        ("003780067", dt.date(2025, 6, 10)),
        ("003780067", dt.date(2025, 7, 10)),
        ("003790067", dt.date(2025, 8, 10)),
    ]
    assert all(r["issue_date_estimated"] for r in out)
    assert problems == ["新窓販 2025-08 10Y: その月の発行が無い"]


def test_two_year_shinmado_goes_to_the_bond_issued_in_the_offer_month():
    # 2年470回は3月1日発行（2月末入札）、471回は4月1日発行（3月末入札）。3月募集は470回（LSEG の実績）
    a470 = dict(auction("2Y", 470, dt.date(2025, 2, 27)), issue_date=dt.date(2025, 3, 1))
    a471 = dict(auction("2Y", 471, dt.date(2025, 3, 27)), issue_date=dt.date(2025, 4, 1))
    out, _ = assign_shinmado([{"kind": "2Y", "offer_month": dt.date(2025, 3, 1), "amount": 152.7695}], [a470, a471])
    assert out[0]["bond_code"] == "004700042"


def test_bonds_take_first_issue_and_flag_inconsistency():
    ds = Dataset(auctions=[auction("10Y", 378, dt.date(2025, 5, 8)), auction("10Y", 378, dt.date(2025, 4, 2))])
    ds.auctions[0]["coupon"] = 1.1
    bonds = ds.bonds()
    assert bonds == [{"bond_code": "003780067", "kind": "10Y", "series": 378, "coupon": 1.0,
                      "issue_date": dt.date(2025, 4, 3), "maturity_date": dt.date(2036, 3, 20)}]
    assert ds.problems and "利率・償還日が違う" in ds.problems[0]

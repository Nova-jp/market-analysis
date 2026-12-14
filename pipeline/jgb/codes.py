"""銘柄コードと種類の対応。

bond_code は ``回号5桁 + 種類4桁``（JSDA / bond_data と同じ形式）。
"""

from __future__ import annotations

# 種類コード -> 種類名
KIND_BY_CODE: dict[str, str] = {
    "0042": "2Y",
    "0044": "4Y",
    "0045": "5Y",
    "0061": "6Y",
    "0067": "10Y",
    "0069": "20Y",
    "0068": "30Y",
    "0054": "40Y",
    "0057": "GX5Y",
    "0058": "GX10Y",
    "0074": "TB",
}
CODE_BY_KIND = {v: k for k, v in KIND_BY_CODE.items()}

# jgb_historical_data.xls のシート名 -> 種類
EXCEL_SHEET_KIND = {
    "2年債": "2Y",
    "4年債": "4Y",
    "5年債": "5Y",
    "6年債": "6Y",
    "10年債": "10Y",
    "20年債": "20Y",
    "30年債": "30Y",
    "40年債": "40Y",
    "GX5年債": "GX5Y",
    "GX10年債": "GX10Y",
}

# 流動性供給・新窓販・買入消却の表に出てくる略称 -> 種類
SHORT_NAME_KIND = {
    "2年債": "2Y",
    "5年債": "5Y",
    "10年債": "10Y",
    "20年債": "20Y",
    "30年債": "30Y",
    "40年債": "40Y",
}

# 入札カレンダー・入札結果の銘柄名 -> 種類（部分一致は使わず、正規化した全体で引く）
AUCTION_NAME_KIND = {
    "2年利付国債": "2Y",
    "5年利付国債": "5Y",
    "10年利付国債": "10Y",
    "20年利付国債": "20Y",
    "30年利付国債": "30Y",
    "40年利付国債": "40Y",
    "5年クライメート・トランジション利付国債": "GX5Y",
    "10年クライメート・トランジション利付国債": "GX10Y",
}

# 競争入札が利回り競争（ダッチ方式）の種類。価格は発行価格、利回りは募入最高利回り。
YIELD_AUCTION_KINDS = {"40Y", "GX5Y", "GX10Y"}


def bond_code(kind: str, series: int) -> str:
    return f"{series:05d}{CODE_BY_KIND[kind]}"


def kind_of(code: str) -> str:
    return KIND_BY_CODE[code[5:]]

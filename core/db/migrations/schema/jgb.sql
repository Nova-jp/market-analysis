-- 国債の発行量（スキーマ jgb）
--
-- 金額はすべて億円・額面。残高を動かす出来事（入札・流動性供給・新窓販・買入消却）を
-- それぞれの表に持ち、jgb.supply_event で1本にまとめる。残高はその累計。
-- 市中残存額（jgb.market_amount）は supply_event と public.boj_holdings から毎回作り直す派生データ。

CREATE SCHEMA IF NOT EXISTS jgb;

-- 銘柄
CREATE TABLE IF NOT EXISTS jgb.bond (
    bond_code      varchar(9) PRIMARY KEY,          -- 回号5桁 + 種類4桁（public.bond_data と同じ）
    kind           text    NOT NULL,                -- 2Y 4Y 5Y 6Y 10Y 20Y 30Y 40Y GX5Y GX10Y TB
    series         integer NOT NULL,
    coupon         numeric,                         -- 表面利率（%）。TB は NULL
    issue_date     date    NOT NULL,                -- 初回発行日
    maturity_date  date    NOT NULL,
    UNIQUE (kind, series)
);

-- 入札（新発・リオープン。TB を含む）
CREATE TABLE IF NOT EXISTS jgb.auction (
    bond_code           varchar(9) NOT NULL REFERENCES jgb.bond,
    auction_date        date    NOT NULL,
    issue_date          date    NOT NULL,           -- 残高が増える日
    method              text    NOT NULL CHECK (method IN ('price', 'yield')),
    planned_amount      numeric,                    -- 発行予定額
    offered_amount      numeric,                    -- 応募額（競争入札）
    competitive_amount  numeric NOT NULL,           -- 競争入札の募入決定額（落札・割当額）
    fixed_rate_amount   numeric,                    -- 定率/非競争（旧制度）
    nonprice1_amount    numeric,                    -- 第Ⅰ非価格競争
    nonprice2_amount    numeric,                    -- 第Ⅱ非価格競争
    amount              numeric GENERATED ALWAYS AS (
                            competitive_amount + COALESCE(fixed_rate_amount, 0)
                            + COALESCE(nonprice1_amount, 0) + COALESCE(nonprice2_amount, 0)
                        ) STORED,                   -- この入札で発行した額の合計
    average_price       numeric,
    average_yield       numeric,
    lowest_price        numeric,                    -- 利回り競争では発行価格
    highest_yield       numeric,
    allotment_ratio     numeric,                    -- 募入最低価格（最高利回り）における案分比率（%）
    source              text    NOT NULL,           -- mof_excel / mof_html
    updated_at          timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (bond_code, auction_date)
);

-- 流動性供給入札（回ごとの結果）
CREATE TABLE IF NOT EXISTS jgb.tap_round (
    round             integer PRIMARY KEY,
    auction_date      date    NOT NULL,
    issue_date        date    NOT NULL,
    zone              text,                         -- 対象の残存期間（カレンダーの表記）
    planned_amount    numeric,
    offered_amount    numeric,
    allocated_amount  numeric NOT NULL,
    max_spread        numeric,                      -- 募入最大利回格差（%）
    average_spread    numeric,                      -- 募入平均利回格差（%）
    allotment_ratio   numeric,
    source            text    NOT NULL,
    updated_at        timestamptz NOT NULL DEFAULT now()
);

-- 流動性供給入札で追加発行した銘柄
CREATE TABLE IF NOT EXISTS jgb.tap_issue (
    round      integer    NOT NULL REFERENCES jgb.tap_round,
    bond_code  varchar(9) NOT NULL REFERENCES jgb.bond,
    amount     numeric    NOT NULL,
    source     text       NOT NULL,                 -- mof_html / legacy（旧 public.bond_auction、照合済み）/ lseg
    PRIMARY KEY (round, bond_code)
);

-- 新型窓口販売方式（募集月ごと）
CREATE TABLE IF NOT EXISTS jgb.shinmado (
    bond_code             varchar(9) NOT NULL REFERENCES jgb.bond,
    offer_month           date    NOT NULL,         -- 募集月の1日
    issue_date            date    NOT NULL,
    issue_date_estimated  boolean NOT NULL,         -- 財務省の発行条件ページで確かめていない（翌月10日とした）
    amount                numeric NOT NULL,
    source                text    NOT NULL,
    PRIMARY KEY (bond_code, offer_month)
);

-- 買入消却（amount は買い入れた額。残高からは引く）
CREATE TABLE IF NOT EXISTS jgb.buyback (
    bond_code    varchar(9) NOT NULL REFERENCES jgb.bond,
    settle_date  date    NOT NULL,
    amount       numeric NOT NULL CHECK (amount > 0),
    source       text    NOT NULL,
    PRIMARY KEY (bond_code, settle_date)
);

-- 入札・流動性供給・新窓販のどれにも載らない発行（財務省の資料に無く、LSEG の残高の差で分かったもの）
-- 例: 2006〜2008年の20年債は入札1回あたり約430億円、入札結果より多く発行されている（日銀乗換の可能性）
CREATE TABLE IF NOT EXISTS jgb.other_issue (
    bond_code    varchar(9) NOT NULL REFERENCES jgb.bond,
    settle_date  date    NOT NULL,
    amount       numeric NOT NULL,
    source       text    NOT NULL,
    note         text,
    PRIMARY KEY (bond_code, settle_date)
);

-- 残高を動かす出来事（増加が正）
CREATE OR REPLACE VIEW jgb.supply_event AS
    SELECT bond_code, issue_date AS settle_date, 'auction'::text AS kind, amount, source
      FROM jgb.auction
    UNION ALL
    SELECT i.bond_code, r.issue_date, 'tap', i.amount, i.source
      FROM jgb.tap_issue i JOIN jgb.tap_round r USING (round)
    UNION ALL
    SELECT bond_code, issue_date, 'shinmado', amount, source
      FROM jgb.shinmado
    UNION ALL
    SELECT bond_code, settle_date, 'buyback', -amount, source
      FROM jgb.buyback
    UNION ALL
    SELECT bond_code, settle_date, 'other', amount, source
      FROM jgb.other_issue;

-- 市中残存額（営業日 × 残存銘柄）
CREATE TABLE IF NOT EXISTS jgb.market_amount (
    trade_date     date       NOT NULL,
    bond_code      varchar(9) NOT NULL REFERENCES jgb.bond,
    outstanding    numeric    NOT NULL,             -- 発行残高（supply_event の累計）
    boj_holding    numeric,                         -- 日銀保有（trade_date 以前で最新の基準日。載っていなければ 0。TB は銘柄別が無いので NULL）
    boj_date       date,                            -- 使った日銀の基準日（公表は2営業日後。公表までは前の基準日を仮に使う）
    market_amount  numeric,                         -- outstanding - boj_holding（TB は NULL）
    PRIMARY KEY (trade_date, bond_code)
);
CREATE INDEX IF NOT EXISTS market_amount_bond_idx ON jgb.market_amount (bond_code, trade_date);

-- 照合の結果
CREATE TABLE IF NOT EXISTS jgb.check_result (
    run_at     timestamptz NOT NULL DEFAULT now(),
    check_name text    NOT NULL,
    bond_code  varchar(9),
    ref        text,                                -- 入札日・回など
    ours       numeric,
    theirs     numeric,
    note       text
);
CREATE INDEX IF NOT EXISTS check_result_run_idx ON jgb.check_result (run_at);

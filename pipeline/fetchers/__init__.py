# pipeline/fetchers — データ収集モジュール
#
# 構造:
#   pipeline/fetchers/
#   ├── jsda/   - JSDA (日本証券業協会) 国債市場データ
#   ├── mof/    - MOF (財務省) 対外証券投資
#   ├── boj/    - BOJ (日本銀行) 保有データ
#   ├── jscc/   - JSCC/JPX IRS/OIS データ
#   └── macro/  - マクロ経済指標（Yahoo Finance / FRED）
#
# 推奨インポートパス:
#   from pipeline.fetchers.jsda import JSDADataCollector
#   from pipeline.jgb.collect import collect  (国債の発行量: 財務省の入札・流動性供給・新窓販)
#   from pipeline.fetchers.boj import BOJHoldingsCollector

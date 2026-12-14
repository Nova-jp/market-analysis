# MOF (財務省) データ収集モジュール
# - 対外及び対内証券売買契約等の状況
#
# 国債の入札・流動性供給・新窓販は pipeline/jgb（スキーマ jgb）で扱う。

from .international_transactions_collector import InternationalTransactionsCollector

__all__ = ["InternationalTransactionsCollector"]

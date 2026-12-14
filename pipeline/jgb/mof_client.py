"""財務省サイトへのアクセス（間隔制御・ディスクキャッシュ付き）。"""

from __future__ import annotations

import logging
import time
from pathlib import Path
from urllib.parse import urljoin, urlparse

import requests

logger = logging.getLogger(__name__)

BASE_URL = "https://www.mof.go.jp"
APPENDIX = f"{BASE_URL}/jgbs/reference/appendix/"

# Excel の公表元（国債関連資料）
JGB_XLS = APPENDIX + "jgb_historical_data.xls"
TAP_XLS = APPENDIX + "ryudousei_historical_data.xls"
TB_XLS = APPENDIX + "fb_historical_data.xls"
BUYBACK_XLS = APPENDIX + "buy-back_historical_data.xls"
SHINMADO_XLS = APPENDIX + "shinmado_suii.xls"


class MofClient:
    """財務省サイトのページ・ファイルを取得する。

    財務省サーバー保護のため、リクエスト間隔を ``interval`` 秒以上空ける。
    ``cache_dir`` を渡すと、取得結果をファイルに保存し、次回はネットワークに出ない
    （``refresh=True`` の URL だけ取り直す）。
    """

    def __init__(self, cache_dir: Path | None = None, interval: float = 30.0, timeout: float = 60.0):
        self.cache_dir = Path(cache_dir) if cache_dir else None
        self.interval = interval
        self.timeout = timeout
        self._last = 0.0
        self.session = requests.Session()
        self.session.headers["User-Agent"] = "Mozilla/5.0 (compatible; jgb-issuance-collector)"

    def _cache_path(self, url: str) -> Path | None:
        if not self.cache_dir:
            return None
        p = urlparse(url)
        # 国会図書館アーカイブの "info:ndljp" など、Windows で使えない文字を置き換える
        return self.cache_dir / p.netloc / p.path.lstrip("/").replace(":", "_")

    def get(self, url: str, refresh: bool = False) -> bytes | None:
        """URL の中身を返す。404 は None。"""
        url = urljoin(BASE_URL, url)
        cp = self._cache_path(url)
        if cp and cp.exists() and not refresh:
            return cp.read_bytes()
        wait = self.interval - (time.monotonic() - self._last)
        if wait > 0:
            time.sleep(wait)
        logger.info("GET %s", url)
        try:
            r = self.session.get(url, timeout=self.timeout)
        finally:
            self._last = time.monotonic()
        if r.status_code == 404:
            logger.info("404: %s", url)
            return None
        r.raise_for_status()
        if cp:
            cp.parent.mkdir(parents=True, exist_ok=True)
            cp.write_bytes(r.content)
        return r.content

    def get_text(self, url: str, refresh: bool = False) -> str | None:
        raw = self.get(url, refresh=refresh)
        if raw is None:
            return None
        for enc in ("utf-8", "cp932"):
            try:
                return raw.decode(enc)
            except UnicodeDecodeError:
                continue
        return raw.decode("utf-8", errors="replace")

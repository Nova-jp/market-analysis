import sys
import os
from pathlib import Path
from datetime import date
import logging

# パスを通す
project_root = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(project_root))

# ログ設定
logging.basicConfig(level=logging.INFO)

def test_boj():
    print("\n=== Testing BOJ Holdings Collector ===")
    try:
        from pipeline.fetchers.boj.holdings_collector import BOJHoldingsCollector
        
        collector = BOJHoldingsCollector(delay_seconds=1.0)
        
        # 2025年のリスト取得
        print("Fetching file list for 2025...")
        links = collector.get_file_links_for_year(2025)
        print(f"Found {len(links)} files for 2025.")
        
        target_link = None
        if links:
            target_link = links[0]
        else:
            print("No files found for 2025. Trying 2024...")
            links = collector.get_file_links_for_year(2024)
            print(f"Found {len(links)} files for 2024.")
            if links:
                target_link = links[0]

        if target_link:
            print(f"Testing download and parse for: {target_link['url']}")
            try:
                records = collector.download_and_parse(target_link)
                print(f"Successfully parsed {len(records)} records.")
                if records:
                    print("\n--- BOJ Holdings Samples (First 5) ---")
                    for r in records[:5]:
                        print(r)
            except Exception as e:
                print(f"Error parsing BOJ data: {e}")
        else:
            print("No files found to test.")

    except Exception as e:
        print(f"BOJ Collector Error: {e}")

if __name__ == "__main__":
    test_boj()

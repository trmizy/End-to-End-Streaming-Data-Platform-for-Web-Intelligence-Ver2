"""
Crawler - Đọc dữ liệu web, đẩy JSON vào Redpanda (topic: crawler_data)
Cấu hình qua biến môi trường trong crawler-deployment.yaml
"""
import os
import json
import time
import logging
from datetime import datetime, timezone

import requests
from bs4 import BeautifulSoup
from confluent_kafka import Producer

# ── Cấu hình (đọc từ env vars) ──────────────────────────────
KAFKA_BROKERS    = os.environ.get("KAFKA_BROKERS",   "redpanda.bigdata.svc.cluster.local:9092")
KAFKA_TOPIC      = os.environ.get("KAFKA_TOPIC",     "crawler_data")
TARGET_URL       = os.environ.get("TARGET_URL",      "https://vnexpress.net")
CRAWL_INTERVAL   = int(os.environ.get("CRAWL_INTERVAL_SECONDS", "30"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
log = logging.getLogger(__name__)

# ── Kafka Producer ───────────────────────────────────────────
producer = Producer({
    "bootstrap.servers": KAFKA_BROKERS,
    "client.id":         "bigdata-crawler",
    "acks":              "all",          # Đảm bảo message được ghi vào ít nhất 1 replica
    "retries":           5,
    "retry.backoff.ms":  500,
})

def on_delivery(err, msg):
    if err:
        log.error(f"Produce thất bại: {err}")
    else:
        log.debug(f"Đã gửi → topic={msg.topic()} partition={msg.partition()} offset={msg.offset()}")

# ── Logic crawl (thay thế phần này theo nguồn dữ liệu thực tế) ──
def crawl(url: str) -> list[dict]:
    """
    Template crawl VnExpress.
    Thay đổi selector CSS cho phù hợp với trang web bạn muốn cào.
    """
    headers = {"User-Agent": "Mozilla/5.0 (compatible; BigDataCrawler/1.0)"}
    response = requests.get(url, headers=headers, timeout=15)
    response.raise_for_status()

    soup = BeautifulSoup(response.text, "lxml")
    articles = []

    # --- Điều chỉnh selector tại đây ---
    for item in soup.select("article.item-news"):
        title_tag = item.select_one("h3.title-news a, h2.title-news a")
        if not title_tag:
            continue

        articles.append({
            "title":      title_tag.get_text(strip=True),
            "url":        title_tag.get("href", ""),
            "source":     url,
            "crawled_at": datetime.now(timezone.utc).isoformat(),
        })

    return articles[:20]   # Giới hạn 20 bài mỗi lần crawl

# ── Vòng lặp chính ───────────────────────────────────────────
def main():
    log.info(f"Crawler khởi động | URL={TARGET_URL} | Topic={KAFKA_TOPIC} | Interval={CRAWL_INTERVAL}s")

    while True:
        try:
            items = crawl(TARGET_URL)
            if not items:
                log.warning("Không có bài nào được cào, kiểm tra lại selector CSS.")
            else:
                for item in items:
                    producer.produce(
                        topic=KAFKA_TOPIC,
                        value=json.dumps(item, ensure_ascii=False).encode("utf-8"),
                        callback=on_delivery,
                    )
                producer.flush()
                log.info(f"Đã produce {len(items)} messages vào topic '{KAFKA_TOPIC}'")

        except requests.RequestException as e:
            log.error(f"Lỗi HTTP khi crawl: {e}")
        except Exception as e:
            log.error(f"Lỗi không xác định: {e}", exc_info=True)

        time.sleep(CRAWL_INTERVAL)

if __name__ == "__main__":
    main()

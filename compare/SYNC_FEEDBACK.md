# Feedback đồng bộ pipeline — Hadoop team

## Tóm tắt

Sau khi review `Ver2PipelineRunner1.java`, cần thực hiện **3 thay đổi** để output của Hadoop pipeline khớp hoàn toàn với Spark pipeline.

---

## Thay đổi 1 — Bỏ bonus/penalty trong `long_term_score`

**File**: `src/main/java/com/hk2/crypto/ver2/Ver2PipelineRunner1.java`  
**Method**: `loadTopCoins()`  
**Vị trí**: phần "Step 4: Final Score, Bonus/Penalty, Signal"

**Hiện tại** (cần xóa 2 dòng bonus/penalty + clamp):
```java
double baseScore = 0.2 * (m.prVol + m.prTaker + m.prFlow + m.prWhale + m.prBullish);
// Bonus: volume đang tăng dần — khớp Spark: +0.05 khi volume_trend > 1.2
double score = (m.volTrend > 1.2) ? baseScore + 0.05 : baseScore;
// Penalty: cá mập đang xả mạnh — khớp Spark: -0.10 khi whale_buy_ratio < 0.40
score = (m.whaleRatio < 0.40) ? score - 0.10 : score;
// Clamp [0.0, 1.0]
m.totalScore = Math.max(0.0, Math.min(1.0, score));
```

**Sửa thành**:
```java
double baseScore = 0.2 * (m.prVol + m.prTaker + m.prFlow + m.prWhale + m.prBullish);
m.totalScore = baseScore;
```

**Lý do**: Spark pipeline (`analysis_top_coins.py`) không có bonus/penalty. Cần giống nhau để so sánh output công bằng.

---

## Thay đổi 2 — Bỏ toàn bộ block `mart_whale_alerts`

**File**: `src/main/java/com/hk2/crypto/ver2/Ver2PipelineRunner1.java`  
**Method**: `loadFactTradesAndMarts()`  
**Vị trí**: sau dòng `log("mart_trade_metrics inserted rows=" + stats.size());`

**Xóa toàn bộ block sau**:
```java
// ── mart_whale_alerts from fact_recent_trades JOIN mart_trade_metrics ──
try (Statement st = conn.createStatement()) {
    st.execute("TRUNCATE mart_whale_alerts");
    st.execute(
        "INSERT INTO mart_whale_alerts(...) " +
        "SELECT ... " +
        "FROM fact_recent_trades r JOIN mart_trade_metrics m ..." +
        "WHERE r.quote_qty >= m.whale_threshold"
    );
}
conn.commit();
log("mart_whale_alerts refreshed");
```

**Lý do**: Spark pipeline không có bảng `mart_whale_alerts`. Bảng này không nằm trong schema chung của 2 team.

---

## Thay đổi 3 — Bật `--with-recent-trades` mặc định

**File**: `src/main/java/com/hk2/crypto/ver2/Ver2PipelineRunner1.java`  
**Vị trí**: `main()` method, dòng khai báo `withRecentTrades`

**Hiện tại**:
```java
boolean withRecentTrades = argList.contains("--with-recent-trades");
```

**Sửa thành**:
```java
boolean withRecentTrades = true;
```

**Lý do**: `fact_recent_trades` (top-50 trades/symbol) là bảng chung của 2 pipeline. Spark cũng sẽ ghi bảng này. Cần bật mặc định để luôn có dữ liệu, không phụ thuộc vào flag khi chạy.

---

## Xác nhận — Không cần đổi tên

`fact_recent_trades` trong code Java đã **đúng tên** rồi. Không cần thay đổi gì thêm về tên bảng.

---

## Tóm tắt các bảng output sau khi đồng bộ

| Bảng | Hadoop | Spark | Ghi chú |
|------|--------|-------|---------|
| `dim_symbols` | ✅ | ✅ | |
| `fact_klines` | ✅ | ✅ | |
| `fact_ticker_24h_snapshots` | ✅ | ✅ | |
| `fact_recent_trades` | ✅ (top-50/symbol) | ✅ (top-50/symbol) | Hadoop cần bật mặc định |
| `mart_trade_metrics` | ✅ | ✅ | |
| `mart_top_coins` | ✅ | ✅ | Sau khi bỏ bonus/penalty |
| `mart_whale_alerts` | ❌ Xóa | ❌ Không có | Bỏ khỏi Hadoop |

## Công thức `long_term_score` sau khi đồng bộ

```
long_term_score = 0.2 × (pr_volume + pr_taker_buy + pr_money_flow + pr_whale_buy + pr_bullish)
```

Cả 2 pipeline dùng `PERCENT_RANK()` trên 5 yếu tố, weight đều nhau 20%.

# Phản hồi kết quả benchmark — Đồng bộ tiêu chí so sánh

Chào team,

Mình đã xem qua kết quả bên bạn gửi (`hadoop_100mb_result.sql`, `mart_trade_metrics_hadoop.csv`, `mart_top_coins_hadoop.csv`). Schema và cấu trúc bảng tương thích tốt, tuy nhiên có một số điểm cần đồng bộ lại để kết quả 2 bên có thể so sánh công bằng trong bài báo:

---

## 1. Thiếu dữ liệu thời gian (quan trọng nhất)

Bên mình chưa nhận được log T1/T2/T3 từ bên bạn. Đây là số liệu cốt lõi của bài báo. Bạn vui lòng đo và gửi lại theo format sau:

```
dataset, run_number, timestamp_iso, t1_sec, t2_sec, t3_sec, status, notes
100MB, 1, 2026-04-25T08:00:00+07:00, ..., ..., ..., ok, ""
100MB, 2, ...
...
100MB, 5, ...
```

Trong đó:
- **T1** = thời gian từ lúc bắt đầu `hdfs dfs -put` đến khi confirm xong toàn bộ files trên HDFS
- **T2** = thời gian từ lúc submit MapReduce job đầu tiên đến khi **toàn bộ output đã ghi xong**
- **T3** = T1 + T2
- Chạy **5 lần**, truncate/reset toàn bộ output trước mỗi lần chạy

Chi tiết cách đo xem thêm trong file `BENCHMARK_CRITERIA.md` đính kèm.

---

## 2. Số lượng symbols không khớp

| | Spark/K3s (bên mình) | Hadoop (bên bạn) |
|--|----------------------|------------------|
| Số symbols | 100 | 25 |

Để so sánh công bằng, cả 2 bên cần chạy trên **cùng bộ file CSV 100MB** (18 files, 100 symbols).  
Bạn xác nhận lại bộ dữ liệu đầu vào đang dùng có phải cùng file không?

---

## 3. `mart_top_coins` trống

File `mart_top_coins_hadoop.csv` bên bạn gửi không có dữ liệu. Bảng này là output của stage phân tích cuối cùng (top N coins theo volume/signal). Bên mình có output đầy đủ cho bảng này.

Nếu bên bạn chưa implement stage này thì cần ghi rõ trong bài báo là pipeline Hadoop xử lý đến stage nào để tránh so sánh không công bằng.

---

## 4. Một dòng rác trong `dim_symbols`

Trong file kết quả bên bạn có dòng sau:

```sql
INSERT INTO public.dim_symbols VALUES (546, 'SYMBOLS', 'SYMBOLS', '', ...);
```

Đây là **header của file CSV bị đọc nhầm thành data**. Bạn kiểm tra lại bước đọc file đầu vào — không ảnh hưởng lớn đến so sánh nhưng nên fix để kết quả sạch hơn.

---

## Tóm tắt những gì cần bổ sung

| Hạng mục | Trạng thái | Yêu cầu |
|----------|-----------|---------|
| Log T1/T2/T3 (5 runs) | ❌ Chưa có | **Cần gửi gấp** |
| Dataset 100 symbols | ⚠️ Chỉ có 25 | Xác nhận lại input |
| `mart_top_coins` | ❌ Trống | Chạy lại hoặc ghi rõ chưa implement |
| Dòng rác `SYMBOLS` | ⚠️ Có | Fix và chạy lại |

---

Mình đính kèm file `BENCHMARK_CRITERIA.md` mô tả chi tiết cách đo thời gian và format log để 2 bên thống nhất.  
Bạn gửi lại kết quả khi có nhé. Cảm ơn!

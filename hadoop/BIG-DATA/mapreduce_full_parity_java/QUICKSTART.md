# Ver2PipelineRunner - Hướng dẫn chạy nhanh

## 📋 Các bước chạy Java MapReduce Pipeline

### **Bước 1: Biên dịch (Maven)**

```bash
cd "d:\HK2_2025_2026\big data\cuoiky\hadoop\mapreduce_full_parity_java"

# Biên dịch và tạo JAR
mvn clean package -DskipTests

# Hoặc nếu muốn chạy unit tests
mvn clean package
```

**Kết quả**: 
- `target/mapreduce-full-parity-java-1.0.0.jar` (fat JAR với tất cả dependencies)

---

### **Bước 2: Chuẩn bị dữ liệu trên HDFS**

Trước khi chạy MapReduce, upload dữ liệu lên HDFS từ Master node:

```bash
# SSH vào Master
ssh hadoop@100.116.75.54

# Tạo thư mục HDFS
hdfs dfs -mkdir -p /data/{klines,trades,ticker_24h,staging,output_java}

# Upload dữ liệu (từ local /data hoặc từ Windows)
# Ví dụ: nếu dữ liệu đã có trên local filesystem
hdfs dfs -put /tmp/data/klines/* /data/klines/
hdfs dfs -put /tmp/data/trades/* /data/trades/
hdfs dfs -put /tmp/data/ticker_24h/* /data/ticker_24h/

# Kiểm tra dữ liệu
hdfs dfs -ls /data/
hdfs dfs -ls /data/klines/
```

---

### **Bước 3: Cấu hình PostgreSQL**

Chương trình sẽ kết nối đến PostgreSQL để:
1. Đọc `dim_symbols` (danh sách các trading pairs)
2. Ghi dữ liệu vào các bảng: `fact_klines`, `fact_trades`, `mart_top_coins`, ...

**Thiết lập biến môi trường**:

#### Linux/Mac/WSL:
```bash
export PGHOST=100.116.75.54          # IP Master hoặc localhost
export PGPORT=5432
export PGDATABASE=crypto_dw
export PGUSER=dwuser
export PGPASSWORD=dwpassword

# Kiểm tra kết nối
psql -h $PGHOST -U $PGUSER -d $PGDATABASE -c "SELECT COUNT(*) FROM dim_symbols;"
```

#### Windows PowerShell:
```powershell
$env:PGHOST = "100.116.75.54"
$env:PGPORT = "5432"
$env:PGDATABASE = "crypto_dw"
$env:PGUSER = "dwuser"
$env:PGPASSWORD = "dwpassword"

# Kiểm tra kết nối
psql -h $env:PGHOST -U $env:PGUSER -d $env:PGDATABASE -c "SELECT COUNT(*) FROM dim_symbols;"
```

---

### **Bước 4: Chạy chương trình**

#### **Cách 1: Chạy từ Linux/WSL**

```bash
# Chạy script (tự động set biến môi trường)
bash d:\HK2_2025_2026\big data\cuoiky\hadoop\mapreduce_full_parity_java\run.sh

# Hoặc chạy trực tiếp:
hadoop jar d:\HK2_2025_2026\big data\cuoiky\hadoop\mapreduce_full_parity_java\target\mapreduce-full-parity-java-1.0.0.jar
```

#### **Cách 2: Chạy từ Windows PowerShell**

```powershell
# Chạy script PowerShell
. d:\HK2_2025_2026\big data\cuoiky\hadoop\mapreduce_full_parity_java\run.ps1

# Hoặc chạy trực tiếp:
hadoop jar "d:\HK2_2025_2026\big data\cuoiky\hadoop\mapreduce_full_parity_java\target\mapreduce-full-parity-java-1.0.0.jar"
```

---

### **Bước 5: Kiểm tra kết quả**

```bash
# 1. Xem output từ MapReduce
hdfs dfs -ls /data/output_java/

# 2. Xem kết quả top coins
hdfs dfs -cat /data/output_java/mart_top_coins_mr/part-r-00000

# 3. Kiểm tra database
psql -h 100.116.75.54 -U dwuser -d crypto_dw << EOF
  SELECT * FROM mart_top_coins ORDER BY rank LIMIT 10;
  SELECT * FROM mart_trade_metrics LIMIT 5;
  SELECT * FROM fact_klines LIMIT 5;
EOF

# 4. Xem logs MapReduce
$HADOOP_HOME/logs/
```

---

## 🔧 Cấu hình nâng cao

### **Thay đổi HDFS paths**

Nếu dữ liệu của bạn ở thư mục khác:

```bash
export HDFS_KLINES_BASE=/custom/path/klines
export HDFS_TRADES_BASE=/custom/path/trades
export HDFS_TICKER_BASE=/custom/path/ticker
export HDFS_OUTPUT=/custom/path/output
```

### **Thay đổi PostgreSQL host**

Nếu PostgreSQL ở máy khác:

```bash
export PGHOST=192.168.1.100
export PGPORT=5432
export PGDATABASE=crypto_dw
export PGUSER=dwuser
export PGPASSWORD=dwpassword
```

---

## 📊 Pipeline hoạt động

Ver2PipelineRunner chạy **6 bước tuần tự**:

1. **[1/6] dim_symbols**: Đọc ticker_24h.csv → Trích symbol → Upsert vào `dim_symbols`
2. **[2/6] fact_klines**: MapReduce xử lý klines CSV → Tải vào `fact_klines`
3. **[3/6] resample**: Resample klines 1m → 5m, 15m, 30m, 1h, 4h, 1d
4. **[4/6] fact_trades**: MapReduce xử lý trades → Tính whale metrics → Tải `fact_trades`, `mart_trade_metrics`
5. **[5/6] ticker_24h**: MapReduce xử lý ticker snapshot → Tải `fact_ticker_24h_snapshots`
6. **[6/6] mart_top_coins**: **MapReduce với Percent-Rank Scoring** → Xác định Top 10 coins có khả năng tăng giá

### **Top Coins Scoring Logic (Bước 6)**

```
Input: Klines data (1d timeframe)
  ↓
Mapper: Trích volume, trades, taker_ratio, bullish_ratio, volume_trend
  ↓
Reducer: Gom nhóm theo symbol, tính metric cho mỗi coin
  ↓
Scoring: 
  - Tính 5 percent-ranks: volume, taker_ratio, money_flow, whale_ratio, bullish_ratio
  - Score = 0.2 × (rank_volume + rank_taker + rank_flow + rank_whale + rank_bullish)
  - Signal: ACCUMULATING (whale > 0.6 AND bullish > 0.6)
           DISTRIBUTING (whale < 0.4 OR bullish < 0.35)
           NEUTRAL
  ↓
Output: Top 10 coins với score cao nhất → Lưu vào `mart_top_coins`
```

---

## ❌ Troubleshooting

### **Lỗi: "JAR file not found"**
```
→ Build lại: mvn clean package -DskipTests
```

### **Lỗi: "Cannot connect to HDFS"**
```
→ Kiểm tra Hadoop running: jps
→ Kiểm tra name node: hdfs dfsadmin -report
```

### **Lỗi: "PostgreSQL connection failed"**
```
→ Kiểm tra PostgreSQL running: psql -h $PGHOST -U $PGUSER -d $PGDATABASE -c "SELECT 1;"
→ Kiểm tra credentials: PGUSER, PGPASSWORD
```

### **Lỗi: "File not found: /data/klines"**
```
→ Upload dữ liệu: hdfs dfs -put /local/path/* /data/klines/
```

### **MapReduce fails: "Out of memory"**
```
→ Giảm số reducer: spark job đơn giản hóa → hoặc tăng Hadoop memory
```

---

## 📝 Lệnh hữu ích

```bash
# Xóa output cũ trước khi chạy lại
hdfs dfs -rm -r /data/output_java

# Xem logs từ Hadoop
tail -100f $HADOOP_HOME/logs/hadoop-hadoop-namenode-*.log

# Kiểm tra job running
yarn application -list
yarn application -status <application_id>

# Kill job nếu cần
yarn application -kill <application_id>
```

---

**Hết! Chúc bạn chạy thành công! 🚀**

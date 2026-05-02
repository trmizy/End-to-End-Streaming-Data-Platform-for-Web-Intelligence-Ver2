package com.hk2.crypto.ver2;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

public class Ver2PipelineRunner {

    private static final String DEFAULT_KLINES_BASE = "/data/klines";
    private static final String DEFAULT_TRADES_BASE = "/data/trades";
    private static final String DEFAULT_TICKER_BASE = "/data/ticker_24h";
    private static final String DEFAULT_STAGING = "/data/staging";
    private static final String DEFAULT_OUTPUT = "/data/output_java";
    private static final String TOP_COINS_TIMEFRAME = "1d";
    private static final int TOP_COINS_LIMIT = 10;

    private static final List<String> QUOTE_SUFFIX = Arrays.asList(
        "USDT", "BUSD", "USDC", "FDUSD", "BTC", "ETH", "BNB", "TRY", "EUR"
    );

    public static void main(String[] args) throws Exception {
        List<String> argList = Arrays.asList(args);
        boolean skipPg = argList.contains("--no-pg")
                      || "true".equalsIgnoreCase(System.getenv("SKIP_PG"));
        boolean pgOnly = argList.contains("--pg-only");
        Configuration conf = new Configuration();

        String hdfsKlinesBase = env("HDFS_KLINES_BASE", DEFAULT_KLINES_BASE);
        String hdfsTradesBase = env("HDFS_TRADES_BASE", DEFAULT_TRADES_BASE);
        String hdfsTickerBase = env("HDFS_TICKER_BASE", DEFAULT_TICKER_BASE);
        String hdfsStaging = env("HDFS_STAGING", DEFAULT_STAGING);
        String hdfsOutput = env("HDFS_OUTPUT", DEFAULT_OUTPUT);

        String symbolMapPath = hdfsStaging + "/symbol_map.tsv";
        String outFactKlines = hdfsOutput + "/fact_klines";
        String outResample = hdfsOutput + "/resample_klines";
        String outTrades = hdfsOutput + "/fact_trades";
        String outTicker = hdfsOutput + "/ticker_24h";
        String outTopCoins = hdfsOutput + "/mart_top_coins_mr";

        log("========================================================");
        log("Java MapReduce Pipeline (DATA VER.2)");
        log("Klines: " + hdfsKlinesBase);
        log("Trades: " + hdfsTradesBase);
        log("Ticker: " + hdfsTickerBase);
        log("Output: " + hdfsOutput);
        log(pgOnly  ? "MODE: --pg-only (skip MR, write existing HDFS output → PostgreSQL)"
          : skipPg ? "MODE: --no-pg (MR only, skip DB writes)"
                   : "MODE: full (MR + DB writes)");
        log("========================================================");

        long pipelineStart = System.currentTimeMillis();
        long mrMs = 0L;
        long pgMs = 0L;
        long t;

        FileSystem fs = FileSystem.get(conf);
        fs.mkdirs(new Path(hdfsStaging));
        fs.mkdirs(new Path(hdfsOutput));

        if (pgOnly) {
            // Bỏ qua MR, chỉ đọc HDFS output đã có và ghi vào PostgreSQL
            try (Connection conn = openPg()) {
                stepDimSymbols(fs, conn, hdfsTickerBase, symbolMapPath);
                t = System.currentTimeMillis(); loadFactKlines(fs, conn, outFactKlines);  pgMs += System.currentTimeMillis() - t;
                t = System.currentTimeMillis(); loadFactKlines(fs, conn, outResample);    pgMs += System.currentTimeMillis() - t;
                t = System.currentTimeMillis(); loadFactTradesAndMarts(fs, conn, outTrades); pgMs += System.currentTimeMillis() - t;
                t = System.currentTimeMillis(); loadTicker(fs, conn, outTicker);          pgMs += System.currentTimeMillis() - t;
                t = System.currentTimeMillis(); loadTopCoins(fs, conn, outTopCoins);      pgMs += System.currentTimeMillis() - t;
            }
        } else if (skipPg) {
            stepDimSymbols(fs, null, hdfsTickerBase, symbolMapPath);
            mrMs += runFactKlinesMR(conf, hdfsKlinesBase, outFactKlines);
            mrMs += runResampleMR(conf, outFactKlines, outResample);
            mrMs += runFactTradesMR(conf, hdfsTradesBase, outTrades);
            mrMs += runTickerMR(conf, hdfsTickerBase, outTicker);
            mrMs += runTopCoinsMR(conf, outResample, outTopCoins);
        } else {
            try (Connection conn = openPg()) {
                stepDimSymbols(fs, conn, hdfsTickerBase, symbolMapPath);

                mrMs += runFactKlinesMR(conf, hdfsKlinesBase, outFactKlines);
                t = System.currentTimeMillis(); loadFactKlines(fs, conn, outFactKlines); pgMs += System.currentTimeMillis() - t;

                mrMs += runResampleMR(conf, outFactKlines, outResample);
                t = System.currentTimeMillis(); loadFactKlines(fs, conn, outResample); pgMs += System.currentTimeMillis() - t;

                mrMs += runFactTradesMR(conf, hdfsTradesBase, outTrades);
                t = System.currentTimeMillis(); loadFactTradesAndMarts(fs, conn, outTrades); pgMs += System.currentTimeMillis() - t;

                mrMs += runTickerMR(conf, hdfsTickerBase, outTicker);
                t = System.currentTimeMillis(); loadTicker(fs, conn, outTicker); pgMs += System.currentTimeMillis() - t;

                mrMs += runTopCoinsMR(conf, outResample, outTopCoins);
                t = System.currentTimeMillis(); loadTopCoins(fs, conn, outTopCoins); pgMs += System.currentTimeMillis() - t;
            }
        }

        long totalMs = System.currentTimeMillis() - pipelineStart;
        log("========================================================");
        log("Java pipeline complete (VER.2)");
        log(String.format("Total elapsed time: %d min %d sec (%d ms)",
                totalMs / 60000, (totalMs % 60000) / 1000, totalMs));
        log("========================================================");
        System.out.printf("T_COMPUTE=%.1fs%n", mrMs / 1000.0);
        System.out.printf("T_PG_WRITE=%.1fs%n", pgMs / 1000.0);
        System.out.printf("T_TOTAL=%.1fs%n", totalMs / 1000.0);
        System.out.println("MR_STATUS=SUCCEEDED");
    }

    private static void stepDimSymbols(FileSystem fs, Connection conn, String tickerBase, String symbolMapPath) throws Exception {
        log("START [1/6] dim_symbols");

        Set<String> symbols = new HashSet<>();
        Path ticker = new Path(tickerBase);
        if (fs.exists(ticker)) {
            RemoteIterator<LocatedFileStatus> it = fs.listFiles(ticker, true);
            while (it.hasNext()) {
                LocatedFileStatus st = it.next();
                String name = st.getPath().getName().toLowerCase(Locale.ROOT);
                if (!(name.endsWith(".csv") || name.startsWith("part-"))) {
                    continue;
                }
                try (FSDataInputStream in = fs.open(st.getPath());
                     BufferedReader br = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = br.readLine()) != null) {
                        if (line.trim().isEmpty() || isHeaderLine(line)) {
                            continue;
                        }
                        List<String> cols = parseCsvLine(line);
                        if (cols.isEmpty()) {
                            continue;
                        }
                        String sym = safeGet(cols, 0).toUpperCase(Locale.ROOT);
                        if (!sym.isEmpty()) {
                            symbols.add(sym);
                        }
                    }
                }
            }
        }

        List<String> sorted = new ArrayList<>(symbols);
        sorted.sort(String::compareTo);

        Path out = new Path(symbolMapPath);
        if (fs.exists(out)) {
            fs.delete(out, false);
        }
        try (FSDataOutputStream os = fs.create(out, true)) {
            for (String sym : sorted) {
                String[] bq = splitBaseQuote(sym);
                String line = sym + "\t" + bq[0] + "\t" + bq[1] + "\n";
                os.write(line.getBytes(StandardCharsets.UTF_8));
            }
        }

        log("[1/6] dim_symbols -> symbols=" + sorted.size() + ", map=" + symbolMapPath);

        if (conn == null) {
            log("END   [1/6] dim_symbols (HDFS only, skip DB)");
            return;
        }

        String upsert = "INSERT INTO dim_symbols(symbol_code, base_asset, quote_asset) " +
            "VALUES (?, ?, ?) " +
            "ON CONFLICT (symbol_code) DO UPDATE SET " +
            "base_asset = EXCLUDED.base_asset, " +
            "quote_asset = EXCLUDED.quote_asset, " +
            "updated_at = NOW()";

        try (PreparedStatement ps = conn.prepareStatement(upsert)) {
            for (String sym : sorted) {
                String[] bq = splitBaseQuote(sym);
                ps.setString(1, sym);
                ps.setString(2, bq[0]);
                ps.setString(3, bq[1]);
                ps.addBatch();
            }
            ps.executeBatch();
        }

        log("END   [1/6] dim_symbols");
    }

    private static long runFactKlinesMR(Configuration conf, String input, String output) throws Exception {
        log("START [2/6] fact_klines MR");
        long t0 = System.currentTimeMillis();
        Job job = Job.getInstance(conf, "java-fact-klines-ver2");
        job.setJarByClass(Ver2PipelineRunner.class);
        job.setMapperClass(KlinesMapper.class);
        job.setReducerClass(PassthroughFirstReducer.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.getConfiguration().setBoolean("mapreduce.input.fileinputformat.input.dir.recursive", true);
        int numReducers = calculateOptimalReducers(new Path(input), conf);
        job.setNumReduceTasks(numReducers);
        log("  fact_klines: using " + numReducers + " reducers");

        FileInputFormat.addInputPath(job, new Path(input));
        Path out = new Path(output);
        out.getFileSystem(conf).delete(out, true);
        FileOutputFormat.setOutputPath(job, out);

        if (!job.waitForCompletion(true)) {
            throw new RuntimeException("fact_klines MR failed");
        }
        long elapsed = System.currentTimeMillis() - t0;
        log(String.format("END   [2/6] fact_klines MR — elapsed %.1f s", elapsed / 1000.0));
        return elapsed;
    }

    private static long runResampleMR(Configuration conf, String input, String output) throws Exception {
        log("START [3/6] resample_klines MR");
        long t0 = System.currentTimeMillis();
        Job job = Job.getInstance(conf, "java-resample-klines-ver2");
        job.setJarByClass(Ver2PipelineRunner.class);
        job.setMapperClass(ResampleMapper.class);
        job.setReducerClass(ResampleReducer.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.getConfiguration().setBoolean("mapreduce.input.fileinputformat.input.dir.recursive", true);
        int numReducers = calculateOptimalReducers(new Path(input), conf);
        job.setNumReduceTasks(numReducers);
        log("  resample_klines: using " + numReducers + " reducers");

        FileInputFormat.addInputPath(job, new Path(input));
        Path out = new Path(output);
        out.getFileSystem(conf).delete(out, true);
        FileOutputFormat.setOutputPath(job, out);

        if (!job.waitForCompletion(true)) {
            throw new RuntimeException("resample MR failed");
        }
        long elapsed = System.currentTimeMillis() - t0;
        log(String.format("END   [3/6] resample_klines MR — elapsed %.1f s", elapsed / 1000.0));
        return elapsed;
    }

    private static long runFactTradesMR(Configuration conf, String input, String output) throws Exception {
        log("START [4/6] fact_trades MR");
        long t0 = System.currentTimeMillis();
        Job job = Job.getInstance(conf, "java-fact-trades-ver2");
        job.setJarByClass(Ver2PipelineRunner.class);
        job.setMapperClass(TradesMapper.class);
        job.setReducerClass(PassthroughFirstReducer.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.getConfiguration().setBoolean("mapreduce.input.fileinputformat.input.dir.recursive", true);
        int numReducers = calculateOptimalReducers(new Path(input), conf);
        job.setNumReduceTasks(numReducers);
        log("  fact_trades: using " + numReducers + " reducers");

        FileInputFormat.addInputPath(job, new Path(input));
        Path out = new Path(output);
        out.getFileSystem(conf).delete(out, true);
        FileOutputFormat.setOutputPath(job, out);

        if (!job.waitForCompletion(true)) {
            throw new RuntimeException("fact_trades MR failed");
        }
        long elapsed = System.currentTimeMillis() - t0;
        log(String.format("END   [4/6] fact_trades MR — elapsed %.1f s", elapsed / 1000.0));
        return elapsed;
    }

    private static long runTickerMR(Configuration conf, String input, String output) throws Exception {
        log("START [5/6] ticker_24h MR");
        long t0 = System.currentTimeMillis();
        Job job = Job.getInstance(conf, "java-ticker-24h-ver2");
        job.setJarByClass(Ver2PipelineRunner.class);
        job.setMapperClass(TickerMapper.class);
        job.setReducerClass(PassthroughFirstReducer.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.getConfiguration().setBoolean("mapreduce.input.fileinputformat.input.dir.recursive", true);
        int numReducers = calculateOptimalReducers(new Path(input), conf);
        job.setNumReduceTasks(numReducers);
        log("  ticker_24h: using " + numReducers + " reducers");

        FileInputFormat.addInputPath(job, new Path(input));
        Path out = new Path(output);
        out.getFileSystem(conf).delete(out, true);
        FileOutputFormat.setOutputPath(job, out);

        if (!job.waitForCompletion(true)) {
            throw new RuntimeException("ticker_24h MR failed");
        }
        long elapsed = System.currentTimeMillis() - t0;
        log(String.format("END   [5/6] ticker_24h MR — elapsed %.1f s", elapsed / 1000.0));
        return elapsed;
    }

    private static long runTopCoinsMR(Configuration conf, String input, String output) throws Exception {
        log("START [6/6] mart_top_coins MR");
        long t0 = System.currentTimeMillis();
        Job job = Job.getInstance(conf, "java-mart-top-coins-ver2");
        job.setJarByClass(Ver2PipelineRunner.class);
        job.setMapperClass(TopCoinsMapper.class);
        job.setReducerClass(TopCoinsReducer.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.getConfiguration().setBoolean("mapreduce.input.fileinputformat.input.dir.recursive", true);
        job.setNumReduceTasks(1);  // Final reduction to 1 for top coins

        FileInputFormat.addInputPath(job, new Path(input));
        Path out = new Path(output);
        out.getFileSystem(conf).delete(out, true);
        FileOutputFormat.setOutputPath(job, out);

        if (!job.waitForCompletion(true)) {
            throw new RuntimeException("mart_top_coins MR failed");
        }
        long elapsed = System.currentTimeMillis() - t0;
        log(String.format("END   [6/6] mart_top_coins MR — elapsed %.1f s", elapsed / 1000.0));
        return elapsed;
    }

    private static void loadFactKlines(FileSystem fs, Connection conn, String outputPath) throws Exception {
        log("LOAD fact_klines from: " + outputPath);

        Map<String, Long> symbolMap = loadSymbolMap(conn);
        String sql = "INSERT INTO fact_klines(" +
            "symbol_id, interval_code, open_time, close_time, " +
            "open_price, high_price, low_price, close_price, " +
            "volume_base, volume_quote, num_trades, taker_buy_quote_volume" +
            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) " +
            "ON CONFLICT (symbol_id, interval_code, open_time) DO UPDATE SET " +
            "close_time = EXCLUDED.close_time, " +
            "open_price = EXCLUDED.open_price, " +
            "high_price = EXCLUDED.high_price, " +
            "low_price = EXCLUDED.low_price, " +
            "close_price = EXCLUDED.close_price, " +
            "volume_base = EXCLUDED.volume_base, " +
            "volume_quote = EXCLUDED.volume_quote, " +
            "num_trades = EXCLUDED.num_trades, " +
            "taker_buy_quote_volume = EXCLUDED.taker_buy_quote_volume";

        int[] state = {0, 0}; // [batchSize, total]
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            processPartLines(fs, outputPath, line -> {
                // Format: SYMBOL\tinterval\topenTime\tcloseTime|open|high|low|close|vol|quote|trades|taker\t
                String[] parts = line.split("\t", -1);
                if (parts.length < 4) return;
                Long symbolId = symbolMap.get(parts[0]);
                if (symbolId == null) return;
                String[] v = parts[3].split("\\|", -1);
                if (v.length < 8) return;

                ps.setLong(1, symbolId);
                ps.setString(2, parts[1]);               // interval_code
                ps.setTimestamp(3, tsFromMillis(parts[2]));  // open_time
                ps.setTimestamp(4, tsFromMillis(v[0]));      // close_time
                ps.setBigDecimal(5, dec(v[1]));   // open_price
                ps.setBigDecimal(6, dec(v[2]));   // high_price
                ps.setBigDecimal(7, dec(v[3]));   // low_price
                ps.setBigDecimal(8, dec(v[4]));   // close_price
                ps.setBigDecimal(9, dec(v[5]));   // volume_base
                ps.setBigDecimal(10, dec(v[6]));  // volume_quote
                ps.setLong(11, longVal(v[7]));    // num_trades
                ps.setBigDecimal(12, v.length > 8 ? dec(v[8]) : BigDecimal.ZERO); // taker_buy_quote
                ps.addBatch();
                state[0]++;
                state[1]++;
                if (state[0] >= 2000) {
                    ps.executeBatch();
                    state[0] = 0;
                }
            });
            if (state[0] > 0) {
                ps.executeBatch();
            }
        }

        log("fact_klines upsert rows=" + state[1]);
    }

    private static void loadFactTradesAndMarts(FileSystem fs, Connection conn, String outputPath) throws Exception {
        log("LOAD fact_raw_trades from: " + outputPath);
        Map<String, Long> symbolMap = loadSymbolMap(conn);

        // ── Pass 1: streaming stats + top-50 per symbol ────────────────────
        // stats: [sum_quote, sum_quote_sq, count, buy_vol, sell_vol]
        Map<String, double[]> stats = new HashMap<>();
        // top50: sorted by "tradeTime_tradeId" ASC; remove oldest (first) when >50
        Map<String, java.util.TreeMap<String, String>> top50 = new HashMap<>();

        processPartLines(fs, outputPath, line -> {
            // Format: SYMBOL\ttradeId\ttradeTime|price|qtyBase|quoteQty|isBuyerMaker|isBestMatch\t
            String[] parts = line.split("\t", -1);
            if (parts.length < 3) return;
            String sym = parts[0];
            if (!symbolMap.containsKey(sym)) return;
            String[] v = parts[2].split("\\|", -1);
            if (v.length < 6) return;

            long tradeId   = longVal(parts[1]);
            long tradeTime = longVal(v[0]);
            double quoteQty;
            try { quoteQty = Double.parseDouble(v[3].trim()); } catch (Exception ex) { return; }
            boolean isBuyerMaker = boolVal(v[4]);

            // Running stats for metrics computation
            double[] s = stats.computeIfAbsent(sym, k -> new double[]{0, 0, 0, 0, 0});
            s[0] += quoteQty;             // sum_quote
            s[1] += quoteQty * quoteQty;  // sum_quote_sq
            s[2]++;                        // count
            if (!isBuyerMaker) s[3] += quoteQty; else s[4] += quoteQty;

            // Maintain top-50 most recent trades per symbol
            java.util.TreeMap<String, String> heap = top50.computeIfAbsent(sym, k -> new java.util.TreeMap<>());
            heap.put(String.format("%020d_%020d", tradeTime, tradeId), line);
            if (heap.size() > 50) { heap.pollFirstEntry(); } // drop oldest
        });

        // Compute whale thresholds
        Map<String, Double> thresholds = new HashMap<>();
        for (Map.Entry<String, double[]> e : stats.entrySet()) {
            double[] s = e.getValue();
            long n = (long) s[2];
            if (n == 0) continue;
            double avg = s[0] / n;
            double variance = n > 1 ? (s[1] - s[0] * s[0] / n) / (n - 1) : 0;
            double stddev = Math.sqrt(Math.max(variance, 0));
            thresholds.put(e.getKey(), Math.max(avg + 2 * stddev, avg * 3));
        }

        // ── Pass 2: compute whale buy/sell volumes ─────────────────────────
        Map<String, double[]> whaleMap = new HashMap<>();
        processPartLines(fs, outputPath, line -> {
            String[] parts = line.split("\t", -1);
            if (parts.length < 3) return;
            Double threshold = thresholds.get(parts[0]);
            if (threshold == null || threshold <= 0) return;
            String[] v = parts[2].split("\\|", -1);
            if (v.length < 6) return;
            double quoteQty;
            try { quoteQty = Double.parseDouble(v[3].trim()); } catch (Exception ex) { return; }
            if (quoteQty < threshold) return;
            double[] w = whaleMap.computeIfAbsent(parts[0], k -> new double[]{0, 0});
            if (!boolVal(v[4])) w[0] += quoteQty; else w[1] += quoteQty;
        });

        // ── Delete old fact_raw_trades for processed symbols ───────────────
        try (PreparedStatement ps = conn.prepareStatement("DELETE FROM fact_raw_trades WHERE symbol_id = ?")) {
            for (String sym : top50.keySet()) {
                Long sid = symbolMap.get(sym);
                if (sid != null) { ps.setLong(1, sid); ps.addBatch(); }
            }
            ps.executeBatch();
        }

        // ── Insert top-50 per symbol into fact_raw_trades ─────────────────
        String rawSql = "INSERT INTO fact_raw_trades(" +
            "symbol_id, trade_id, trade_time, price, qty_base, quote_qty, is_buyer_maker, is_best_match" +
            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (symbol_id, trade_id) DO NOTHING";
        int rawTotal = 0;
        int[] rawBatch = {0};
        try (PreparedStatement ps = conn.prepareStatement(rawSql)) {
            for (Map.Entry<String, java.util.TreeMap<String, String>> e : top50.entrySet()) {
                Long symbolId = symbolMap.get(e.getKey());
                if (symbolId == null) continue;
                for (String line : e.getValue().values()) {
                    String[] parts = line.split("\t", -1);
                    if (parts.length < 3) continue;
                    String[] v = parts[2].split("\\|", -1);
                    if (v.length < 6) continue;
                    ps.setLong(1, symbolId);
                    ps.setLong(2, longVal(parts[1]));
                    ps.setTimestamp(3, tsFromMillis(v[0]));
                    ps.setBigDecimal(4, dec(v[1]));
                    ps.setBigDecimal(5, dec(v[2]));
                    ps.setBigDecimal(6, dec(v[3]));
                    ps.setBoolean(7, boolVal(v[4]));
                    ps.setBoolean(8, boolVal(v[5]));
                    ps.addBatch(); rawBatch[0]++; rawTotal++;
                    if (rawBatch[0] >= 2000) { ps.executeBatch(); rawBatch[0] = 0; }
                }
            }
            if (rawBatch[0] > 0) ps.executeBatch();
        }
        log("fact_raw_trades inserted rows=" + rawTotal);

        // ── Insert mart_trade_metrics directly from streamed stats ─────────
        try (Statement st = conn.createStatement()) { st.execute("TRUNCATE mart_trade_metrics"); }
        String metricsSql = "INSERT INTO mart_trade_metrics(" +
            "symbol_id, total_buy_volume, total_sell_volume, money_flow, total_trades, " +
            "whale_threshold, whale_buy_volume, whale_sell_volume, whale_buy_ratio, computed_at" +
            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NOW())";
        try (PreparedStatement ps = conn.prepareStatement(metricsSql)) {
            for (String sym : stats.keySet()) {
                Long symbolId = symbolMap.get(sym);
                if (symbolId == null) continue;
                double[] s = stats.get(sym);
                double[] w = whaleMap.getOrDefault(sym, new double[]{0, 0});
                double thr = thresholds.getOrDefault(sym, 0.0);
                double buyVol = s[3], sellVol = s[4], wB = w[0], wS = w[1];
                double ratio = (wB + wS) > 0 ? wB / (wB + wS) : 0.5;
                ps.setLong(1, symbolId);
                ps.setBigDecimal(2, BigDecimal.valueOf(buyVol));
                ps.setBigDecimal(3, BigDecimal.valueOf(sellVol));
                ps.setBigDecimal(4, BigDecimal.valueOf(buyVol - sellVol));
                ps.setLong(5, (long) s[2]);
                ps.setBigDecimal(6, BigDecimal.valueOf(thr));
                ps.setBigDecimal(7, BigDecimal.valueOf(wB));
                ps.setBigDecimal(8, BigDecimal.valueOf(wS));
                ps.setBigDecimal(9, BigDecimal.valueOf(ratio));
                ps.addBatch();
            }
            ps.executeBatch();
        }
        log("mart_trade_metrics inserted rows=" + stats.size());

        // ── mart_whale_alerts from fact_raw_trades JOIN mart_trade_metrics ──
        try (Statement st = conn.createStatement()) {
            st.execute("TRUNCATE mart_whale_alerts");
            st.execute(
                "INSERT INTO mart_whale_alerts(symbol_id, trade_time, direction, price, quote_qty, size_multiplier, alert_level, computed_at) " +
                "SELECT r.symbol_id, r.trade_time, " +
                " CASE WHEN r.is_buyer_maker = FALSE THEN 'BUY' ELSE 'SELL' END, " +
                " r.price, r.quote_qty, " +
                " CASE WHEN m.whale_threshold > 0 THEN r.quote_qty / m.whale_threshold ELSE 0 END, " +
                " CASE WHEN m.whale_threshold > 0 AND r.quote_qty >= m.whale_threshold * 3 THEN 'MEGA' " +
                "      WHEN m.whale_threshold > 0 AND r.quote_qty >= m.whale_threshold * 2 THEN 'WHALE' " +
                "      ELSE 'LARGE' END, NOW() " +
                "FROM fact_raw_trades r JOIN mart_trade_metrics m ON r.symbol_id = m.symbol_id " +
                "WHERE r.quote_qty >= m.whale_threshold"
            );
        }
        log("mart_whale_alerts refreshed");
    }

    private static void loadTicker(FileSystem fs, Connection conn, String outputPath) throws Exception {
        log("LOAD fact_ticker_24h_snapshots from: " + outputPath);
        Map<String, Long> symbolMap = loadSymbolMap(conn);
        String sql = "INSERT INTO fact_ticker_24h_snapshots(" +
            "symbol_id, snapshot_time, price_change, price_change_percent, last_price, high_price, low_price, volume_base_24h, volume_quote_24h, trade_count" +
            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) " +
            "ON CONFLICT (symbol_id, snapshot_time) DO UPDATE SET " +
            "price_change = EXCLUDED.price_change, " +
            "price_change_percent = EXCLUDED.price_change_percent, " +
            "last_price = EXCLUDED.last_price, " +
            "high_price = EXCLUDED.high_price, " +
            "low_price = EXCLUDED.low_price, " +
            "volume_base_24h = EXCLUDED.volume_base_24h, " +
            "volume_quote_24h = EXCLUDED.volume_quote_24h, " +
            "trade_count = EXCLUDED.trade_count";

        int[] state = {0, 0}; // [batchSize, total]
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            processPartLines(fs, outputPath, line -> {
                // Format: SYMBOL\tsnapshot\tpriceChange|priceChangePct|lastPrice|highPrice|lowPrice|vol|quoteVol|count\t
                String[] parts = line.split("\t", -1);
                if (parts.length < 3) return;
                Long symbolId = symbolMap.get(parts[0]);
                if (symbolId == null) return;
                String[] v = parts[2].split("\\|", -1);
                if (v.length < 8) return;
                ps.setLong(1, symbolId);
                ps.setTimestamp(2, tsFromMillis(parts[1]));  // snapshot_time
                ps.setBigDecimal(3, dec(v[0]));   // price_change
                ps.setBigDecimal(4, dec(v[1]));   // price_change_percent
                ps.setBigDecimal(5, dec(v[2]));   // last_price
                ps.setBigDecimal(6, dec(v[3]));   // high_price
                ps.setBigDecimal(7, dec(v[4]));   // low_price
                ps.setBigDecimal(8, dec(v[5]));   // volume_base_24h
                ps.setBigDecimal(9, dec(v[6]));   // volume_quote_24h
                ps.setLong(10, longVal(v[7]));    // trade_count
                ps.addBatch();
                state[0]++;
                state[1]++;
                if (state[0] >= 2000) {
                    ps.executeBatch();
                    state[0] = 0;
                }
            });
            if (state[0] > 0) {
                ps.executeBatch();
            }
        }

        log("fact_ticker_24h_snapshots upsert rows=" + state[1]);
    }

    private static class Metrics {
        String symbol;
        double volume, trades, takerRatio, bullishRatio, volTrend;
        double moneyFlow = 0, whaleRatio = 0.5;
        double moneyFlowFilled = 0;
        double prVol, prTaker, prFlow, prWhale, prBullish, totalScore;
        String signal;
    }

    private static void loadTopCoins(FileSystem fs, Connection conn, String outputPath) throws Exception {
        log("LOAD mart_top_coins (Scoring Mode) from: " + outputPath);

        Map<String, Long> symbolMap = loadSymbolMap(conn);
        
        // Step 1: Read MR output (Metrics per symbol)
        List<Metrics> list = new ArrayList<>();

        processPartLines(fs, outputPath, line -> {
            // SYMBOL \t volume | trades | takerRatio | bullishRatio | volTrend
            String[] parts = line.split("\\t", -1);
            if (parts.length < 2) return;
            String[] v = parts[1].split("\\|", -1);
            if (v.length < 5) return;
            
            Metrics m = new Metrics();
            m.symbol = parts[0].trim().toUpperCase(Locale.ROOT);
            m.volume = dec(v[0]).doubleValue();
            m.trades = dec(v[1]).doubleValue();
            m.takerRatio = dec(v[2]).doubleValue();
            m.bullishRatio = dec(v[3]).doubleValue();
            m.volTrend = dec(v[4]).doubleValue();
            list.add(m);
        });

        // Step 2: Join with mart_trade_metrics from DB
        try (Statement st = conn.createStatement(); 
             ResultSet rs = st.executeQuery("SELECT s.symbol_code, m.money_flow, m.whale_buy_ratio " +
                                           "FROM mart_trade_metrics m JOIN dim_symbols s ON m.symbol_id = s.symbol_id")) {
            Map<String, double[]> tMetrics = new HashMap<>();
            while (rs.next()) {
                tMetrics.put(rs.getString("symbol_code"), new double[]{rs.getDouble("money_flow"), rs.getDouble("whale_buy_ratio")});
            }
            for (Metrics m : list) {
                double[] tm = tMetrics.get(m.symbol);
                if (tm != null) {
                    m.moneyFlow = tm[0];
                    m.whaleRatio = tm[1];
                }
                if (Double.isNaN(m.whaleRatio)) {
                    m.whaleRatio = 0.5;
                }
                if (Double.isNaN(m.takerRatio)) {
                    m.takerRatio = 0.5;
                }
                if (Double.isNaN(m.bullishRatio)) {
                    m.bullishRatio = 0.5;
                }
                m.moneyFlowFilled = Double.isNaN(m.moneyFlow) ? 0.0 : m.moneyFlow;
            }
        }

        // Step 3: Calculate Percent Ranks
        calculatePercentRank(list, (a, b) -> Double.compare(a.volume, b.volume), (m, rank) -> m.prVol = rank);
        calculatePercentRank(list, (a, b) -> Double.compare(a.takerRatio, b.takerRatio), (m, rank) -> m.prTaker = rank);
        calculatePercentRank(list, (a, b) -> Double.compare(a.moneyFlowFilled, b.moneyFlowFilled), (m, rank) -> m.prFlow = rank);
        calculatePercentRank(list, (a, b) -> Double.compare(a.whaleRatio, b.whaleRatio), (m, rank) -> m.prWhale = rank);
        calculatePercentRank(list, (a, b) -> Double.compare(a.bullishRatio, b.bullishRatio), (m, rank) -> m.prBullish = rank);

        // Step 4: Final Score, Bonus/Penalty, Signal — khớp với Spark analysis_top_coins.py
        for (Metrics m : list) {
            double baseScore = 0.2 * (m.prVol + m.prTaker + m.prFlow + m.prWhale + m.prBullish);
            // Bonus: volume đang tăng dần (tích lũy) — khớp Spark: +0.05 khi volume_trend > 1.2
            double score = (m.volTrend > 1.2) ? baseScore + 0.05 : baseScore;
            // Penalty: cá mập đang xả mạnh — khớp Spark: -0.10 khi whale_buy_ratio < 0.40
            score = (m.whaleRatio < 0.40) ? score - 0.10 : score;
            // Clamp [0.0, 1.0] — khớp Spark: greatest(0, least(1, score))
            m.totalScore = Math.max(0.0, Math.min(1.0, score));

            if (m.whaleRatio > 0.6 && m.bullishRatio > 0.6) m.signal = "ACCUMULATING";
            else if (m.whaleRatio < 0.4 || m.bullishRatio < 0.35) m.signal = "DISTRIBUTING";
            else m.signal = "NEUTRAL";
        }

        list.sort((a, b) -> Double.compare(b.totalScore, a.totalScore));

        // Step 5: Save to DB (append mode to match Spark)
        String sql = "INSERT INTO mart_top_coins(" +
            "timeframe, rank, symbol_id, symbol_code, total_volume_quote, total_num_trades, " +
            "avg_taker_buy_ratio, bullish_ratio, volume_trend, money_flow, whale_buy_ratio, " +
            "long_term_score, signal, computed_at" +
            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NOW())";

        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            int rank = 1;
            for (Metrics m : list) {
                if (rank > TOP_COINS_LIMIT) break;
                Long sid = symbolMap.get(m.symbol);
                if (sid == null) continue;

                ps.setString(1, TOP_COINS_TIMEFRAME);
                ps.setInt(2, rank);
                ps.setLong(3, sid);
                ps.setString(4, m.symbol);
                ps.setBigDecimal(5, BigDecimal.valueOf(m.volume));
                ps.setLong(6, (long)m.trades);
                ps.setBigDecimal(7, BigDecimal.valueOf(m.takerRatio));
                ps.setBigDecimal(8, BigDecimal.valueOf(m.bullishRatio));
                ps.setBigDecimal(9, BigDecimal.valueOf(m.volTrend));
                ps.setBigDecimal(10, BigDecimal.valueOf(m.moneyFlow));
                ps.setBigDecimal(11, BigDecimal.valueOf(m.whaleRatio));
                ps.setBigDecimal(12, BigDecimal.valueOf(m.totalScore));
                ps.setString(13, m.signal);
                ps.addBatch();
                rank++;
            }
            ps.executeBatch();
            log("mart_top_coins (Scoring) inserted rows=" + (rank - 1));
        }
    }

    private interface RankSetter { void set(Metrics m, double rank); }
    private static void calculatePercentRank(List<Metrics> list, Comparator<Metrics> comp, RankSetter setter) {
        if (list.isEmpty()) return;
        List<Metrics> sorted = new ArrayList<>(list);
        sorted.sort(comp);
        int n = sorted.size();
        int i = 0;
        while (i < n) {
            int j = i;
            while (j + 1 < n && comp.compare(sorted.get(j), sorted.get(j + 1)) == 0) {
                j++;
            }
            // Spark percent_rank semantics with ties: (rank - 1) / (n - 1), rank starts at 1
            double pr = (n > 1) ? (double) i / (n - 1) : 0.0;
            for (int k = i; k <= j; k++) {
                setter.set(sorted.get(k), pr);
            }
            i = j + 1;
        }
    }

    private static String readResource(String path) throws Exception {
        InputStream is = Ver2PipelineRunner.class.getClassLoader().getResourceAsStream(path);
        if (is == null) {
            throw new RuntimeException("Missing resource: " + path);
        }
        StringBuilder sb = new StringBuilder();
        try (BufferedReader br = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8))) {
            String line;
            while ((line = br.readLine()) != null) {
                sb.append(line).append('\n');
            }
        }
        return sb.toString();
    }

    private static Connection openPg() throws Exception {
        String host = env("PGHOST", "localhost");
        String port = env("PGPORT", "5432");
        String db = env("PGDATABASE", "crypto_dw");
        String user = env("PGUSER", "dwuser");
        String pass = env("PGPASSWORD", "dwpassword");

        String jdbc = "jdbc:postgresql://" + host + ":" + port + "/" + db;
        return DriverManager.getConnection(jdbc, user, pass);
    }

    private static Map<String, Long> loadSymbolMap(Connection conn) throws Exception {
        Map<String, Long> out = new HashMap<>();
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery("SELECT symbol_id, symbol_code FROM dim_symbols")) {
            while (rs.next()) {
                out.put(rs.getString("symbol_code"), rs.getLong("symbol_id"));
            }
        }
        return out;
    }

    @FunctionalInterface
    interface LineConsumer {
        void accept(String line) throws Exception;
    }

    private static void processPartLines(FileSystem fs, String outputPath, LineConsumer consumer) throws Exception {
        RemoteIterator<LocatedFileStatus> it = fs.listFiles(new Path(outputPath), true);
        while (it.hasNext()) {
            LocatedFileStatus st = it.next();
            String name = st.getPath().getName();
            if (!name.startsWith("part-")) {
                continue;
            }
            try (FSDataInputStream in = fs.open(st.getPath());
                 BufferedReader br = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
                String line;
                while ((line = br.readLine()) != null) {
                    if (!line.trim().isEmpty()) {
                        consumer.accept(line);
                    }
                }
            }
        }
    }

    private static String env(String key, String fallback) {
        String v = System.getenv(key);
        if (v == null || v.isEmpty()) {
            return fallback;
        }
        return v;
    }

    private static void log(String s) {
        System.out.println("[" + LocalDateTime.now() + "] " + s);
    }

    private static BigDecimal dec(String s) {
        try {
            return new BigDecimal(s.trim());
        } catch (Exception e) {
            return BigDecimal.ZERO;
        }
    }

    private static long longVal(String s) {
        try {
            return Long.parseLong(s.trim());
        } catch (Exception e) {
            return 0L;
        }
    }

    private static boolean boolVal(String s) {
        String v = s.trim().toLowerCase(Locale.ROOT);
        return "1".equals(v) || "true".equals(v) || "t".equals(v) || "yes".equals(v);
    }

    private static Timestamp tsFromMillis(String s) {
        long millis = longVal(s);
        if (millis <= 0) {
            return Timestamp.from(Instant.EPOCH);
        }
        return new Timestamp(millis);
    }

    private static String[] splitBaseQuote(String symbol) {
        for (String q : QUOTE_SUFFIX) {
            if (symbol.endsWith(q) && symbol.length() > q.length()) {
                return new String[]{symbol.substring(0, symbol.length() - q.length()), q};
            }
        }
        return new String[]{symbol, ""};
    }

    private static String safeGet(List<String> cols, int idx) {
        return idx >= 0 && idx < cols.size() ? cols.get(idx).trim() : "";
    }

    private static List<String> parseCsvLine(String line) {
        List<String> out = new ArrayList<>();
        StringBuilder cur = new StringBuilder();
        boolean inQuote = false;
        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (c == '"') {
                if (inQuote && i + 1 < line.length() && line.charAt(i + 1) == '"') {
                    cur.append('"');
                    i++;
                } else {
                    inQuote = !inQuote;
                }
            } else if (c == ',' && !inQuote) {
                out.add(cur.toString());
                cur.setLength(0);
            } else {
                cur.append(c);
            }
        }
        out.add(cur.toString());
        return out;
    }

    private static String inferIntervalFromPath(String path) {
        String p = path.toLowerCase(Locale.ROOT);
        if (p.contains("_1m")) return "1m";
        if (p.contains("_5m")) return "5m";
        if (p.contains("_15m")) return "15m";
        if (p.contains("_30m")) return "30m";
        if (p.contains("_1h")) return "1h";
        if (p.contains("_4h")) return "4h";
        if (p.contains("_1d")) return "1d";
        if (p.contains("_1w")) return "1w";
        return "1m";
    }

    private static boolean isHeaderLine(String line) {
        String l = line.trim().toLowerCase(Locale.ROOT);
        return l.startsWith("symbol") || l.startsWith("trade_id") || l.startsWith("open_time");
    }

    private static long bucketStart(long tsMs, String interval) {
        long step;
        switch (interval) {
            case "5m": step = 5L * 60L * 1000L; break;
            case "15m": step = 15L * 60L * 1000L; break;
            case "30m": step = 30L * 60L * 1000L; break;
            case "1h": step = 60L * 60L * 1000L; break;
            case "4h": step = 4L * 60L * 60L * 1000L; break;
            case "1d": step = 24L * 60L * 60L * 1000L; break;
            default: step = 60L * 1000L; break;
        }
        return (tsMs / step) * step;
    }

    public static class KlinesMapper extends Mapper<LongWritable, Text, Text, Text> {
        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString();
            if (line.trim().isEmpty()) {
                return;
            }
            if (isHeaderLine(line)) {
                return;
            }

            List<String> c = parseCsvLine(line);
            if (c.isEmpty()) {
                return;
            }

            // klines CSV: open_time(0),open(1),high(2),low(3),close(4),volume(5),
            //             close_time(6),quote_asset_volume(7),num_trades(8),
            //             taker_buy_base_vol(9),taker_buy_quote_vol(10),ignore(11),
            //             symbol(12),open_time_dt(13)
            String first = safeGet(c, 0).toLowerCase(Locale.ROOT);
            if ("open_time".equals(first)) {
                return; // skip header row
            }

            String symbol = safeGet(c, 12).toUpperCase(Locale.ROOT); // symbol is at col 12
            long openTime = longVal(safeGet(c, 0));                   // open_time is at col 0
            if (symbol.isEmpty() || openTime <= 0) {
                return;
            }

            String file = ((FileSplit) context.getInputSplit()).getPath().toString();
            String interval = inferIntervalFromPath(file);
            long closeTime = longVal(safeGet(c, 6));  // close_time at col 6
            String open   = safeGet(c, 1);  // open
            String high   = safeGet(c, 2);  // high
            String low    = safeGet(c, 3);  // low
            String close  = safeGet(c, 4);  // close
            String volume = safeGet(c, 5);  // volume (base)
            String quote  = safeGet(c, 7);  // quote_asset_volume
            String trades = safeGet(c, 8);  // num_trades
            String takerBuyQuote = safeGet(c, 10); // taker_buy_quote_vol

            String outKey = symbol + "|" + interval + "|" + openTime;
            String outVal = closeTime + "|" + open + "|" + high + "|" + low + "|" + close + "|" + volume + "|" + quote + "|" + trades + "|" + takerBuyQuote;
            context.write(new Text(outKey), new Text(outVal));
        }
    }

    public static class TradesMapper extends Mapper<LongWritable, Text, Text, Text> {
        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString();
            if (line.trim().isEmpty()) {
                return;
            }
            if (isHeaderLine(line)) {
                return;
            }
            List<String> c = parseCsvLine(line);
            if (c.size() < 6) {
                return;
            }

            // trades CSV: trade_id(0),price(1),qty(2),quote_qty(3),time(4),is_buyer_maker(5),is_best_match(6)
            String id0 = safeGet(c, 0).toLowerCase(Locale.ROOT);
            if ("trade_id".equals(id0) || "id".equals(id0) || "tradeid".equals(id0)) {
                return; // skip header row
            }

            String file = ((FileSplit) context.getInputSplit()).getPath().toString();
            String[] parts = file.replace("\\", "/").split("/");
            String symbol = parts.length >= 2 ? parts[parts.length - 2].toUpperCase(Locale.ROOT) : "";
            
            // Hỗ trợ cấu trúc phẳng nếu parent folder không phải là mã Symbol hợp lệ
            if (symbol.isEmpty() || symbol.equals("TRADES") || symbol.equals("VER2") || symbol.equals("RAW")) {
                String filename = parts[parts.length - 1];
                if (filename.startsWith("trades_") && filename.endsWith(".csv")) {
                    int end = filename.indexOf('_', 7);
                    if (end > 7) {
                        symbol = filename.substring(7, end).toUpperCase(Locale.ROOT);
                    }
                }
            }
            
            if (symbol.isEmpty()) {
                return;
            }

            String tradeId = safeGet(c, 0);
            // time field is in microseconds; divide by 1000 to get ms (matches Spark: time/1000)
            long tradeTime = longVal(safeGet(c, 4)) / 1000L;
            if (tradeId.isEmpty() || tradeTime <= 0) {
                return;
            }

            String outKey = symbol + "|" + tradeId;
            // price(1),qty_base(2),quote_qty(3),is_buyer_maker(5),is_best_match(6)
            String outVal = tradeTime + "|" + safeGet(c, 1) + "|" + safeGet(c, 2) + "|" + safeGet(c, 3) + "|" + safeGet(c, 5) + "|" + safeGet(c, 6);
            context.write(new Text(outKey), new Text(outVal));
        }
    }

    public static class TickerMapper extends Mapper<LongWritable, Text, Text, Text> {
        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString();
            if (line.trim().isEmpty()) {
                return;
            }
            if (isHeaderLine(line)) {
                return;
            }
            List<String> c = parseCsvLine(line);
            if (c.isEmpty()) {
                return;
            }
            String first = safeGet(c, 0).toLowerCase(Locale.ROOT);
            if ("symbol".equals(first)) {
                return;
            }

            String symbol = safeGet(c, 0).toUpperCase(Locale.ROOT);
            if (symbol.isEmpty()) {
                return;
            }

            // ticker CSV 21 cols: symbol(0),priceChange(1),priceChangePercent(2),
            //   weightedAvgPrice(3),prevClosePrice(4),lastPrice(5),lastQty(6),
            //   bidPrice(7),bidQty(8),askPrice(9),askQty(10),openPrice(11),
            //   highPrice(12),lowPrice(13),volume(14),quoteVolume(15),
            //   openTime(16),closeTime(17),firstId(18),lastId(19),count(20)
            long snapshot = longVal(safeGet(c, 16)); // openTime as snapshot timestamp (ms)
            if (snapshot <= 0) {
                snapshot = System.currentTimeMillis();
            }

            String outKey = symbol + "|" + snapshot;
            // priceChange|priceChangePct|lastPrice|highPrice|lowPrice|volume|quoteVolume|count
            String outVal = safeGet(c, 1) + "|" + safeGet(c, 2) + "|" + safeGet(c, 5) + "|" +
                            safeGet(c, 12) + "|" + safeGet(c, 13) + "|" + safeGet(c, 14) + "|" +
                            safeGet(c, 15) + "|" + safeGet(c, 20);
            context.write(new Text(outKey), new Text(outVal));
        }
    }

    public static class TopCoinsMapper extends Mapper<LongWritable, Text, Text, Text> {
        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString();
            if (line.trim().isEmpty() || isHeaderLine(line)) return;

            // Input from fact_klines MR (tab separated):
            // symbol(0) interval(1) open_time(2) close_time(3) open(4) high(5) low(6)
            // close(7) volume_base(8) volume_quote(9) num_trades(10) taker_buy_quote(11)
            String[] c = line.split("\\t", -1);
            if (c.length < 11) return;

            String symbol = c[0].trim().toUpperCase(Locale.ROOT);
            String interval = c[1].trim().toLowerCase(Locale.ROOT);
            if (!"1d".equals(interval)) return;

            // We need: openTime | openPrice | closePrice | volumeQuote | numTrades | takerBuyQuote
            String outVal = c[2] + "|" + c[4] + "|" + c[7] + "|" + c[9] + "|" + c[10] + "|" + (c.length > 11 ? c[11] : "0");
            context.write(new Text(symbol), new Text(outVal));
        }
    }

    public static class TopCoinsReducer extends Reducer<Text, Text, Text, Text> {
        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            List<String[]> candles = new ArrayList<>();
            for (Text v : values) {
                candles.add(v.toString().split("\\|", -1));
            }
            // Sort by open_time (index 0)
            candles.sort(Comparator.comparingLong(c -> longVal(c[0])));

            double totalVol = 0, totalTrades = 0, totalTakerRatio = 0;
            int bullishCount = 0, count = candles.size();
            
            for (String[] c : candles) {
                double open = dec(c[1]).doubleValue();
                double close = dec(c[2]).doubleValue();
                double vol = dec(c[3]).doubleValue();
                double trades = dec(c[4]).doubleValue();
                double taker = dec(c[5]).doubleValue();

                totalVol += vol;
                totalTrades += trades;
                if (close > open) bullishCount++;
                if (vol > 0) totalTakerRatio += (taker / vol);
            }

            // Volume Trend: Average volume of second half / first half
            double volTrend = 1.0;
            if (count > 1) {
                int mid = count / 2;
                double sum1 = 0, sum2 = 0;
                for (int i = 0; i < mid; i++) sum1 += dec(candles.get(i)[3]).doubleValue();
                for (int i = mid; i < count; i++) sum2 += dec(candles.get(i)[3]).doubleValue();
                double avg1 = sum1 / mid;
                double avg2 = sum2 / (count - mid);
                volTrend = (avg1 > 0) ? avg2 / avg1 : 1.0;
            }

            double bullishRatio = count > 0 ? (double) bullishCount / count : 0.5;
            double avgTakerRatio = count > 0 ? totalTakerRatio / count : 0.5;

            // Output: totalVol | totalTrades | avgTakerRatio | bullishRatio | volTrend | bullishCount | candleCount
            String outVal = String.format(Locale.ROOT, "%.4f|%.0f|%.6f|%.6f|%.6f|%d|%d", 
                totalVol, totalTrades, avgTakerRatio, bullishRatio, volTrend, bullishCount, count);
            context.write(key, new Text(outVal));
        }
    }

    public static class ResampleMapper extends Mapper<LongWritable, Text, Text, Text> {
        private static final String[] TARGET = {"5m", "15m", "30m", "1h", "4h", "1d"};

        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString();
            if (line.trim().isEmpty() || isHeaderLine(line)) return;

            // Input từ PassthroughFirstReducer (fact_klines output), format TAB-separated:
            // symbol(0) \t interval(1) \t openTime(2) \t closeTime|open|high|low|close|vol|quote|trades|taker(3)
            // TextOutputFormat thêm trailing \t cho empty value → c[4] = ""
            String[] c = line.split("\\t", -1);
            if (c.length < 4) return;

            String symbol = c[0].trim();
            long openTime = longVal(c[2]);
            if (symbol.isEmpty() || openTime <= 0) return;

            // c[3] = "closeTime|open|high|low|close|vol|quote|trades|taker"
            String[] v = c[3].split("\\|", -1);
            if (v.length < 9) return;

            long closeTime = longVal(v[0]);
            // v[1]=open, v[2]=high, v[3]=low, v[4]=close, v[5]=vol(base), v[6]=quote, v[7]=trades, v[8]=taker

            for (String interval : TARGET) {
                long b = bucketStart(openTime, interval);
                String outKey = symbol + "|" + interval + "|" + b;
                String outVal = openTime + "|" + closeTime + "|" + v[1] + "|" + v[2] + "|" + v[3] + "|" + v[4] + "|" + v[5] + "|" + v[6] + "|" + v[7] + "|" + (v.length > 8 ? v[8] : "0");
                context.write(new Text(outKey), new Text(outVal));
            }
        }
    }

    public static class ResampleReducer extends Reducer<Text, Text, Text, Text> {
        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            long minOpenTime = Long.MAX_VALUE;
            long maxOpenTime = Long.MIN_VALUE;
            long maxCloseTime = Long.MIN_VALUE;

            BigDecimal openPrice = null;
            BigDecimal closePrice = BigDecimal.ZERO;
            BigDecimal high = null;
            BigDecimal low = null;
            BigDecimal vol = BigDecimal.ZERO;
            BigDecimal quote = BigDecimal.ZERO;
            long trades = 0L;
            BigDecimal taker = BigDecimal.ZERO;

            for (Text v : values) {
                String[] c = v.toString().split("\\|", -1);
                if (c.length < 10) {
                    continue;
                }

                long openTime = longVal(c[0]);
                long closeTime = longVal(c[1]);
                BigDecimal o = dec(c[2]);
                BigDecimal h = dec(c[3]);
                BigDecimal l = dec(c[4]);
                BigDecimal cl = dec(c[5]);

                if (openTime < minOpenTime) {
                    minOpenTime = openTime;
                    openPrice = o;
                }
                if (openTime >= maxOpenTime) {
                    maxOpenTime = openTime;
                    closePrice = cl;
                }
                if (closeTime > maxCloseTime) {
                    maxCloseTime = closeTime;
                }

                high = high == null ? h : high.max(h);
                low = low == null ? l : low.min(l);
                vol = vol.add(dec(c[6]));
                quote = quote.add(dec(c[7]));
                trades += longVal(c[8]);
                taker = taker.add(dec(c[9]));
            }

            if (minOpenTime == Long.MAX_VALUE || openPrice == null || high == null || low == null) {
                return;
            }

            String[] k = key.toString().split("\\|");
            String symbol = k[0];
            String interval = k[1];
            long bucketOpen = longVal(k[2]);

            String out = symbol + "\t" + interval + "\t" + bucketOpen + "\t" + maxCloseTime + "\t" +
                openPrice.toPlainString() + "\t" + high.toPlainString() + "\t" + low.toPlainString() + "\t" + closePrice.toPlainString() + "\t" +
                vol.toPlainString() + "\t" + quote.toPlainString() + "\t" + trades + "\t" + taker.toPlainString();

            context.write(new Text(out), new Text(""));
        }
    }

    public static class PassthroughFirstReducer extends Reducer<Text, Text, Text, Text> {
        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            Text first = null;
            for (Text v : values) {
                first = new Text(v);
                break;
            }
            if (first == null) {
                return;
            }

            String[] k = key.toString().split("\\|");
            if (k.length == 3) {
                String out = k[0] + "\t" + k[1] + "\t" + k[2] + "\t" + first;
                context.write(new Text(out), new Text(""));
            } else if (k.length == 2) {
                String out = k[0] + "\t" + k[1] + "\t" + first;
                context.write(new Text(out), new Text(""));
            }
        }
    }

    // ========== Helper function to calculate optimal number of reducers =========
    private static int calculateOptimalReducers(Path inputPath, Configuration conf) throws IOException {
        // Dynamic reducer calculation based on input data size
        // Rule: 1 reducer per ~50MB of input data, min 1, max 8 for small datasets
        FileSystem fs = inputPath.getFileSystem(conf);
        long totalSize = 0L;
        try {
            if (fs.exists(inputPath)) {
                RemoteIterator<LocatedFileStatus> iter = fs.listFiles(inputPath, true);
                while (iter.hasNext()) {
                    LocatedFileStatus status = iter.next();
                    if (!status.isDirectory()) {
                        totalSize += status.getLen();
                    }
                }
            }
        } catch (Exception e) {
            log("  Warning: Could not determine input size for " + inputPath + ", using default 2 reducers");
            return 2;
        }

        // Converter bytes to MB
        double sizeMB = totalSize / (1024.0 * 1024.0);
        // 1 reducer per 50MB (for small datasets: 100MB → ~2 reducers, 500MB → ~10 reducers)
        int reducers = Math.max(1, (int) Math.ceil(sizeMB / 50.0));
        // Cap at 8 for optimal shuffle/merge performance
        reducers = Math.min(reducers, 8);
        return reducers;
    }
}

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
import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import java.io.BufferedReader;
import java.io.DataInput;
import java.io.DataOutput;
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
        boolean withRecentTrades = argList.contains("--with-recent-trades");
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
        log(pgOnly  ? "MODE: --pg-only (skip MR, write existing HDFS output → PostgreSQL)" + (withRecentTrades ? " +recent-trades" : "")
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
                t = System.currentTimeMillis(); loadFactTradesAndMarts(fs, conn, outTrades, withRecentTrades); pgMs += System.currentTimeMillis() - t;
                t = System.currentTimeMillis(); loadTicker(fs, conn, outTicker);          pgMs += System.currentTimeMillis() - t;
                t = System.currentTimeMillis(); loadTopCoins(fs, conn, outTopCoins);      pgMs += System.currentTimeMillis() - t;
            }
        } else if (skipPg) {
            stepDimSymbols(fs, null, hdfsTickerBase, symbolMapPath);

            mrMs += runFactKlinesMR(conf, hdfsKlinesBase, outFactKlines);
            mrMs += runResampleMR(conf, hdfsKlinesBase, outResample);
            mrMs += runFactTradesMR(conf, hdfsTradesBase, outTrades);
            mrMs += runTickerMR(conf, hdfsTickerBase, outTicker);
            mrMs += runTopCoinsMR(conf, outResample, outTopCoins);
        } else {
            try (Connection conn = openPg()) {
                stepDimSymbols(fs, conn, hdfsTickerBase, symbolMapPath);

                mrMs += runFactKlinesMR(conf, hdfsKlinesBase, outFactKlines);
                mrMs += runResampleMR(conf, hdfsKlinesBase, outResample);
                mrMs += runFactTradesMR(conf, hdfsTradesBase, outTrades);
                mrMs += runTickerMR(conf, hdfsTickerBase, outTicker);

                t = System.currentTimeMillis(); loadFactKlines(fs, conn, outFactKlines);      pgMs += System.currentTimeMillis() - t;
                t = System.currentTimeMillis(); loadFactKlines(fs, conn, outResample);        pgMs += System.currentTimeMillis() - t;
                t = System.currentTimeMillis(); loadFactTradesAndMarts(fs, conn, outTrades, withRecentTrades);  pgMs += System.currentTimeMillis() - t;
                t = System.currentTimeMillis(); loadTicker(fs, conn, outTicker);              pgMs += System.currentTimeMillis() - t;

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
        long mrWallMs = totalMs - pgMs;
        System.out.printf("T_COMPUTE=%.1fs%n", mrWallMs / 1000.0);
        System.out.printf("T_PG_WRITE=%.1fs%n", pgMs / 1000.0);
        System.out.printf("T_TOTAL=%.1fs%n", totalMs / 1000.0);
        System.out.println("MR_STATUS=SUCCEEDED");
    }

    private static void stepDimSymbols(FileSystem fs, Connection conn, String tickerBase, String symbolMapPath) throws Exception {
        log("START [1/6] dim_symbols");

        Set<String> symbols = new HashSet<>();
        FileStatus[] tickerFiles = fs.globStatus(new Path(tickerBase));
        if (tickerFiles != null) {
            for (FileStatus st : tickerFiles) {
                if (!st.isFile()) continue;
                String name = st.getPath().getName().toLowerCase(Locale.ROOT);
                if (!(name.endsWith(".csv") || name.startsWith("part-"))) continue;
                try (FSDataInputStream in = fs.open(st.getPath());
                     BufferedReader br = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = br.readLine()) != null) {
                        if (line.trim().isEmpty() || isHeaderLine(line)) continue;
                        List<String> cols = parseCsvLine(line);
                        if (cols.isEmpty()) continue;
                        String sym = safeGet(cols, 0).toUpperCase(Locale.ROOT);
                        if (!sym.isEmpty()) symbols.add(sym);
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
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.getConfiguration().setBoolean("mapreduce.input.fileinputformat.input.dir.recursive", true);
        job.getConfiguration().setBoolean("mapreduce.map.speculative", false);
        job.setNumReduceTasks(0); // map-only: no shuffle needed for 1-to-1 ETL transform
        FileInputFormat.setMaxInputSplitSize(job, 8 * 1024 * 1024L); // 8MB splits → 3 mappers/20MB, 23/184MB, 92/740MB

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
        job.setCombinerClass(ResampleCombiner.class); // pre-aggregate on mapper node, cuts shuffle 30-60%
        job.setReducerClass(ResampleReducer.class);
        job.setMapOutputKeyClass(KlineKey.class);     // binary key: faster sort than String
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.getConfiguration().setBoolean("mapreduce.input.fileinputformat.input.dir.recursive", true);
        job.getConfiguration().setBoolean("mapreduce.map.speculative", false);
        job.getConfiguration().setBoolean("mapreduce.reduce.speculative", false);
        job.getConfiguration().setInt("mapreduce.task.io.sort.mb", 256);
        job.getConfiguration().setFloat("mapreduce.map.sort.spill.percent", 0.90f);
        FileInputFormat.setMaxInputSplitSize(job, 8 * 1024 * 1024L); // 8MB splits → 3 mappers/20MB, 23/184MB
        job.setNumReduceTasks(conf.getInt("mapreduce.job.reduces", 6));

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
        job.setReducerClass(TradesReducer.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.getConfiguration().setBoolean("mapreduce.input.fileinputformat.input.dir.recursive", true);
        job.getConfiguration().setBoolean("mapreduce.map.speculative", false);
        job.getConfiguration().setBoolean("mapreduce.reduce.speculative", false);
        job.getConfiguration().setInt("mapreduce.task.io.sort.mb", 256);
        job.getConfiguration().setFloat("mapreduce.map.sort.spill.percent", 0.90f);
        job.setNumReduceTasks(3); // 1 per worker node — each handles ~5 symbols in parallel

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
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.getConfiguration().setBoolean("mapreduce.input.fileinputformat.input.dir.recursive", true);
        job.getConfiguration().setBoolean("mapreduce.map.speculative", false);
        job.setNumReduceTasks(0); // map-only: no shuffle needed for 1-to-1 ETL transform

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
        job.getConfiguration().setBoolean("mapreduce.map.speculative", false);
        job.getConfiguration().setBoolean("mapreduce.reduce.speculative", false);
        job.setNumReduceTasks(1); // always 1 output group — no benefit from multiple reducers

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
        conn.commit();
        log("fact_klines upsert rows=" + state[1]);
    }

    private static void loadFactTradesAndMarts(FileSystem fs, Connection conn, String outputPath,
                                               boolean withRecentTrades) throws Exception {
        log("LOAD trade metrics from: " + outputPath + (withRecentTrades ? " (+fact_recent_trades)" : ""));
        Map<String, Long> symbolMap = loadSymbolMap(conn);

        // stats: [sum_quote, sum_quote_sq, count, buy_vol, sell_vol]
        Map<String, double[]> stats = new HashMap<>();
        Map<String, Double> thresholds = new HashMap<>();
        Map<String, double[]> whaleMap = new HashMap<>();
        // top50 only collected when --with-recent-trades is set
        Map<String, java.util.TreeMap<String, String>> top50 = withRecentTrades ? new HashMap<>() : null;

        processPartLines(fs, outputPath, line -> {
            if (line.startsWith("__STATS__\t")) {
                // Format: __STATS__\tSYMBOL\tn|sumQ|sumQSq|buyVol|sellVol|threshold|whaleBuy|whaleSell
                String[] parts = line.split("\t", 3);
                if (parts.length < 3) return;
                String sym = parts[1];
                if (!symbolMap.containsKey(sym)) return;
                String[] v = parts[2].split("\\|", -1);
                if (v.length < 8) return;
                try {
                    long n         = Long.parseLong(v[0].trim());
                    double sumQ    = Double.parseDouble(v[1].trim());
                    double sumQSq  = Double.parseDouble(v[2].trim());
                    double buyVol  = Double.parseDouble(v[3].trim());
                    double sellVol = Double.parseDouble(v[4].trim());
                    double thr     = Double.parseDouble(v[5].trim());
                    double wBuy    = Double.parseDouble(v[6].trim());
                    double wSell   = Double.parseDouble(v[7].trim());
                    stats.put(sym, new double[]{sumQ, sumQSq, (double) n, buyVol, sellVol});
                    thresholds.put(sym, thr);
                    whaleMap.put(sym, new double[]{wBuy, wSell});
                } catch (Exception ex) { /* skip malformed */ }
            } else if (withRecentTrades) {
                // Trade rows: SYMBOL\ttradeId\ttradeTime|price|qtyBase|quoteQty|isBuyerMaker|isBestMatch
                String[] parts = line.split("\t", -1);
                if (parts.length < 3) return;
                String sym = parts[0];
                if (!symbolMap.containsKey(sym)) return;
                String[] v = parts[2].split("\\|", -1);
                if (v.length < 6) return;
                long tradeId   = longVal(parts[1]);
                long tradeTime = longVal(v[0]);
                java.util.TreeMap<String, String> heap = top50.computeIfAbsent(sym, k -> new java.util.TreeMap<>());
                heap.put(String.format("%020d_%020d", tradeTime, tradeId), line);
                if (heap.size() > 50) heap.pollFirstEntry();
            }
        });

        if (withRecentTrades && top50 != null) {
            // ── Delete old fact_recent_trades for processed symbols ────────────
            try (PreparedStatement ps = conn.prepareStatement("DELETE FROM fact_recent_trades WHERE symbol_id = ?")) {
                for (String sym : top50.keySet()) {
                    Long sid = symbolMap.get(sym);
                    if (sid != null) { ps.setLong(1, sid); ps.addBatch(); }
                }
                ps.executeBatch();
            }
            // ── Insert top-50 per symbol into fact_recent_trades ──────────────
            String rawSql = "INSERT INTO fact_recent_trades(" +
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
            conn.commit();
            log("fact_recent_trades inserted rows=" + rawTotal);
        }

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
                "FROM fact_recent_trades r JOIN mart_trade_metrics m ON r.symbol_id = m.symbol_id " +
                "WHERE r.quote_qty >= m.whale_threshold"
            );
        }
        conn.commit();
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

        conn.commit();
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

        // Step 5: Save to DB — truncate first so pg_only is idempotent on retry
        try (Statement st = conn.createStatement()) { st.execute("TRUNCATE mart_top_coins"); }
        String sql = "INSERT INTO mart_top_coins(" +
            "timeframe, rank, symbol_id, symbol_code, total_volume_quote, total_num_trades, " +
            "avg_taker_buy_ratio, bullish_ratio, volume_trend, money_flow, whale_buy_ratio, " +
            "long_term_score, signal, computed_at" +
            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NOW())";

        int rank = 1;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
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
        }
        conn.commit();
        log("mart_top_coins (Scoring) inserted rows=" + (rank - 1));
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
        Connection c = DriverManager.getConnection(jdbc, user, pass);
        c.setAutoCommit(false);
        return c;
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

    private static byte encodeInterval(String interval) {
        switch (interval) {
            case "5m":  return 1;
            case "15m": return 2;
            case "30m": return 3;
            case "1h":  return 4;
            case "4h":  return 5;
            case "1d":  return 6;
            default:    return 0;
        }
    }

    private static String decodeInterval(byte code) {
        switch (code) {
            case 1: return "5m";
            case 2: return "15m";
            case 3: return "30m";
            case 4: return "1h";
            case 5: return "4h";
            case 6: return "1d";
            default: return "1m";
        }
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

    // Custom key for resample shuffle: avoids String construction + GC per record.
    // symbol (UTF-8 bytes), intervalCode (1 byte), bucket (8 bytes) — compareTo uses
    // raw byte comparison for symbol, then numeric compare for interval/bucket.
    public static class KlineKey implements WritableComparable<KlineKey> {
        public String symbol = "";
        public byte   intervalCode;
        public long   bucket;

        public KlineKey() {}

        public void set(String symbol, byte intervalCode, long bucket) {
            this.symbol = symbol;
            this.intervalCode = intervalCode;
            this.bucket = bucket;
        }

        @Override
        public void write(DataOutput out) throws IOException {
            Text.writeString(out, symbol);
            out.writeByte(intervalCode);
            out.writeLong(bucket);
        }

        @Override
        public void readFields(DataInput in) throws IOException {
            symbol = Text.readString(in);
            intervalCode = in.readByte();
            bucket = in.readLong();
        }

        @Override
        public int compareTo(KlineKey o) {
            int cmp = this.symbol.compareTo(o.symbol);
            if (cmp != 0) return cmp;
            cmp = Byte.compare(this.intervalCode, o.intervalCode);
            if (cmp != 0) return cmp;
            return Long.compare(this.bucket, o.bucket);
        }

        @Override
        public boolean equals(Object obj) {
            if (!(obj instanceof KlineKey)) return false;
            KlineKey o = (KlineKey) obj;
            return bucket == o.bucket && intervalCode == o.intervalCode && symbol.equals(o.symbol);
        }

        @Override
        public int hashCode() {
            int h = symbol.hashCode();
            h = 31 * h + intervalCode;
            h = 31 * h ^ (int)(bucket ^ (bucket >>> 32));
            return h;
        }
    }

    public static class KlinesMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text keyOut = new Text();
        private final Text valOut = new Text();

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

            // TextOutputFormat writes "key\tvalue", so key uses tabs to produce the
            // loader-expected format: symbol\tinterval\topenTime\tcloseTime|open|...|taker
            keyOut.set(symbol + "\t" + interval + "\t" + openTime);
            valOut.set(closeTime + "|" + open + "|" + high + "|" + low + "|" + close + "|" + volume + "|" + quote + "|" + trades + "|" + takerBuyQuote);
            context.write(keyOut, valOut);
        }
    }

    public static class TradesMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text keyOut = new Text();
        private final Text valOut = new Text();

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
            String filename = parts[parts.length - 1];
            String symbol = "";

            // Primary: extract from filename pattern trades_{SYMBOL}_*.csv
            if (filename.startsWith("trades_") && filename.endsWith(".csv")) {
                int end = filename.indexOf('_', 7);
                if (end > 7) {
                    symbol = filename.substring(7, end).toUpperCase(Locale.ROOT);
                }
            }

            // Fallback: use parent directory name (flat structure like /ALGOUSDT/trades.csv)
            if (symbol.isEmpty()) {
                symbol = parts.length >= 2 ? parts[parts.length - 2].toUpperCase(Locale.ROOT) : "";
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

            // Key = symbol only so reducer groups all trades per symbol
            // Value = tradeId\ttime|price|qty|quote|maker|best
            keyOut.set(symbol);
            valOut.set(tradeId + "\t" + tradeTime + "|" + safeGet(c, 1) + "|" + safeGet(c, 2) + "|" + safeGet(c, 3) + "|" + safeGet(c, 5) + "|" + safeGet(c, 6));
            context.write(keyOut, valOut);
        }
    }

    public static class TradesReducer extends Reducer<Text, Text, Text, Text> {
        private final Text keyOut = new Text();
        private final Text valOut = new Text();

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            String symbol = key.toString();
            double sumQ = 0, sumQSq = 0, buyVol = 0, sellVol = 0;
            long count = 0;
            java.util.TreeMap<String, String> top50 = new java.util.TreeMap<>();
            List<double[]> whaleCandidates = new ArrayList<>();

            for (Text val : values) {
                // val: tradeId\ttradeTime|price|qty|quoteQty|isBuyerMaker|isBestMatch
                String v = val.toString();
                int tabIdx = v.indexOf('\t');
                if (tabIdx < 0) continue;
                String tradeId = v.substring(0, tabIdx);
                String rest = v.substring(tabIdx + 1);
                String[] fields = rest.split("\\|", -1);
                if (fields.length < 6) continue;
                long tradeTime; double quoteQty; boolean isBuyerMaker;
                try {
                    tradeTime = Long.parseLong(fields[0].trim());
                    quoteQty = Double.parseDouble(fields[3].trim());
                    isBuyerMaker = "true".equalsIgnoreCase(fields[4].trim());
                } catch (Exception e) { continue; }

                sumQ += quoteQty; sumQSq += quoteQty * quoteQty; count++;
                if (!isBuyerMaker) buyVol += quoteQty; else sellVol += quoteQty;

                top50.put(String.format("%020d_%s", tradeTime, tradeId), tradeId + "\t" + rest);
                if (top50.size() > 50) top50.pollFirstEntry();

                whaleCandidates.add(new double[]{quoteQty, isBuyerMaker ? 1.0 : 0.0});
            }

            if (count == 0) return;

            double avg = sumQ / count;
            double variance = count > 1 ? (sumQSq - sumQ * sumQ / count) / (count - 1) : 0;
            double threshold = Math.max(avg + 2 * Math.sqrt(Math.max(variance, 0)), avg * 3);

            double whaleBuy = 0, whaleSell = 0;
            for (double[] td : whaleCandidates) {
                if (td[0] >= threshold) {
                    if (td[1] == 0.0) whaleBuy += td[0]; else whaleSell += td[0];
                }
            }
            whaleCandidates.clear();

            // __STATS__ row: parsed by loadFactTradesAndMarts to get per-symbol stats
            keyOut.set("__STATS__\t" + symbol);
            valOut.set(String.format("%d|%.6f|%.6f|%.6f|%.6f|%.6f|%.6f|%.6f",
                count, sumQ, sumQSq, buyVol, sellVol, threshold, whaleBuy, whaleSell));
            context.write(keyOut, valOut);

            // Top-50 trade rows (≤50 per symbol)
            for (Map.Entry<String, String> e : top50.entrySet()) {
                String tidRest = e.getValue(); // tradeId\ttime|price|qty|quote|maker|best
                int idx = tidRest.indexOf('\t');
                if (idx < 0) continue;
                keyOut.set(symbol + "\t" + tidRest.substring(0, idx));
                valOut.set(tidRest.substring(idx + 1));
                context.write(keyOut, valOut);
            }
        }
    }

    public static class TickerMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text keyOut = new Text();
        private final Text valOut = new Text();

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

            keyOut.set(symbol + "\t" + snapshot);
            valOut.set(safeGet(c, 1) + "|" + safeGet(c, 2) + "|" + safeGet(c, 5) + "|" +
                       safeGet(c, 12) + "|" + safeGet(c, 13) + "|" + safeGet(c, 14) + "|" +
                       safeGet(c, 15) + "|" + safeGet(c, 20));
            context.write(keyOut, valOut);
        }
    }

    public static class TopCoinsMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text keyOut = new Text();
        private final Text valOut = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString();
            if (line.trim().isEmpty() || isHeaderLine(line)) return;

            // Input format (unified with fact_klines): symbol\tinterval\topenTime\tcloseTime|open|high|low|close|vol|quote|trades|taker
            String[] c = line.split("\\t", -1);
            if (c.length < 4) return;

            String symbol = c[0].trim().toUpperCase(Locale.ROOT);
            String interval = c[1].trim().toLowerCase(Locale.ROOT);
            if (!"1d".equals(interval)) return;

            long openTime = longVal(c[2]);
            // c[3] = closeTime|open|high|low|close|vol|quote|trades|taker
            String[] v = c[3].split("\\|", -1);
            if (v.length < 8) return;
            // v[0]=closeTime, v[1]=open, v[4]=close, v[6]=quote, v[7]=trades, v[8]=taker
            keyOut.set(symbol);
            valOut.set(openTime + "|" + v[1] + "|" + v[4] + "|" + v[6] + "|" + v[7] + "|" + (v.length > 8 ? v[8] : "0"));
            context.write(keyOut, valOut);
        }
    }

    public static class TopCoinsReducer extends Reducer<Text, Text, Text, Text> {
        private final Text valOut = new Text();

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
            valOut.set(String.format(Locale.ROOT, "%.4f|%.0f|%.6f|%.6f|%.6f|%d|%d",
                totalVol, totalTrades, avgTakerRatio, bullishRatio, volTrend, bullishCount, count));
            context.write(key, valOut);
        }
    }

    public static class ResampleMapper extends Mapper<LongWritable, Text, KlineKey, Text> {
        private static final String[] TARGET = {"5m", "15m", "30m", "1h", "4h", "1d"};
        private final KlineKey outKey = new KlineKey();
        private final Text     valOut = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString();
            if (line.trim().isEmpty() || isHeaderLine(line)) return;

            // Reads raw klines CSV directly — same columns as KlinesMapper — eliminating
            // the double IO of writing fact_klines to HDFS then reading it back here.
            // Only process 1m source files; skip higher-interval files in the same directory.
            String file = ((FileSplit) context.getInputSplit()).getPath().toString();
            if (!"1m".equals(inferIntervalFromPath(file))) return;

            List<String> c = parseCsvLine(line);
            if (c.isEmpty()) return;
            if ("open_time".equals(safeGet(c, 0).toLowerCase(Locale.ROOT))) return;

            String symbol = safeGet(c, 12).toUpperCase(Locale.ROOT);
            long openTime = longVal(safeGet(c, 0));
            if (symbol.isEmpty() || openTime <= 0) return;

            long closeTime = longVal(safeGet(c, 6));
            String open   = safeGet(c, 1);
            String high   = safeGet(c, 2);
            String low    = safeGet(c, 3);
            String close  = safeGet(c, 4);
            String volume = safeGet(c, 5);
            String quote  = safeGet(c, 7);
            String trades = safeGet(c, 8);
            String taker  = safeGet(c, 10);

            for (String interval : TARGET) {
                long b = bucketStart(openTime, interval);
                outKey.set(symbol, encodeInterval(interval), b);
                valOut.set(openTime + "|" + closeTime + "|" + open + "|" + high + "|" + low + "|" + close + "|" + volume + "|" + quote + "|" + trades + "|" + taker);
                context.write(outKey, valOut);
            }
        }
    }

    // Pre-aggregates OHLCV on each mapper node before shuffle, cutting network traffic 30-60%.
    // Output format is identical to ResampleMapper so ResampleReducer can process it unchanged.
    public static class ResampleCombiner extends Reducer<KlineKey, Text, KlineKey, Text> {
        private final Text valOut = new Text();

        @Override
        protected void reduce(KlineKey key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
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
                if (c.length < 10) continue;
                long openTime  = longVal(c[0]);
                long closeTime = longVal(c[1]);
                BigDecimal o  = dec(c[2]);
                BigDecimal h  = dec(c[3]);
                BigDecimal l  = dec(c[4]);
                BigDecimal cl = dec(c[5]);
                if (openTime < minOpenTime)  { minOpenTime = openTime;  openPrice  = o;  }
                if (openTime >= maxOpenTime) { maxOpenTime = openTime;  closePrice = cl; }
                if (closeTime > maxCloseTime) maxCloseTime = closeTime;
                high  = high == null  ? h : high.max(h);
                low   = low  == null  ? l : low.min(l);
                vol   = vol.add(dec(c[6]));
                quote = quote.add(dec(c[7]));
                trades += longVal(c[8]);
                taker = taker.add(dec(c[9]));
            }
            if (minOpenTime == Long.MAX_VALUE || openPrice == null || high == null || low == null) return;

            // Same format as ResampleMapper output so ResampleReducer processes it identically
            valOut.set(minOpenTime + "|" + maxCloseTime + "|" + openPrice.toPlainString() + "|" +
                high.toPlainString() + "|" + low.toPlainString() + "|" + closePrice.toPlainString() + "|" +
                vol.toPlainString() + "|" + quote.toPlainString() + "|" + trades + "|" + taker.toPlainString());
            context.write(key, valOut);
        }
    }

    public static class ResampleReducer extends Reducer<KlineKey, Text, Text, Text> {
        private final Text keyOut = new Text();
        private final Text valOut = new Text();

        @Override
        protected void reduce(KlineKey key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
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

            // Key fields accessed directly — no String parse needed
            keyOut.set(key.symbol + "\t" + decodeInterval(key.intervalCode) + "\t" + key.bucket);
            valOut.set(maxCloseTime + "|" + openPrice.toPlainString() + "|" + high.toPlainString() + "|" +
                low.toPlainString() + "|" + closePrice.toPlainString() + "|" +
                vol.toPlainString() + "|" + quote.toPlainString() + "|" + trades + "|" + taker.toPlainString());
            context.write(keyOut, valOut);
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
}

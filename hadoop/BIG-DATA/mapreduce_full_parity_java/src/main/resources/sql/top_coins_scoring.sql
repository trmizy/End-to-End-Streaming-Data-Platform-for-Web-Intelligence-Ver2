INSERT INTO mart_top_coins (
    timeframe, rank, symbol_id, symbol_code,
    total_volume_quote, total_num_trades,
    avg_taker_buy_ratio, bullish_ratio, volume_trend,
    money_flow, whale_buy_ratio,
    long_term_score, signal, computed_at
)
WITH
combined AS (
    SELECT
        s.symbol_id,
        s.symbol_code,
        s.total_volume_quote,
        s.total_num_trades,
        s.avg_taker_buy_ratio,
        s.bullish_ratio,
        s.volume_trend,
        m.money_flow,
        m.whale_buy_ratio
    FROM staging_top_coins_input s
    LEFT JOIN mart_trade_metrics m USING (symbol_id)
),
filled AS (
    SELECT
        *,
        COALESCE(avg_taker_buy_ratio::numeric, 0.5) AS avg_taker_buy_ratio_filled,
        COALESCE(bullish_ratio::numeric, 0.5) AS bullish_ratio_filled,
        COALESCE(money_flow::numeric, 0.0) AS money_flow_filled,
        COALESCE(whale_buy_ratio::numeric, 0.5) AS whale_buy_ratio_filled
    FROM combined
),
ranked AS (
    SELECT
        *,
        PERCENT_RANK() OVER (ORDER BY total_volume_quote::numeric ASC) AS pr_volume,
        PERCENT_RANK() OVER (ORDER BY avg_taker_buy_ratio_filled ASC) AS pr_taker,
        PERCENT_RANK() OVER (ORDER BY money_flow_filled ASC) AS pr_flow,
        PERCENT_RANK() OVER (ORDER BY whale_buy_ratio_filled ASC) AS pr_whale,
        PERCENT_RANK() OVER (ORDER BY bullish_ratio_filled ASC) AS pr_bullish
    FROM filled
),
scored AS (
    SELECT
        *,
        0.20 * pr_volume +
        0.20 * pr_taker +
        0.20 * pr_flow +
        0.20 * pr_whale +
        0.20 * pr_bullish AS base_score
    FROM ranked
),
bonused AS (
    SELECT
        *,
        GREATEST(0.0, LEAST(1.0,
            base_score +
            CASE WHEN volume_trend IS NOT NULL AND volume_trend::numeric > 1.2 THEN 0.05 ELSE 0.0 END -
            CASE WHEN whale_buy_ratio IS NOT NULL AND whale_buy_ratio::numeric < 0.40 THEN 0.10 ELSE 0.0 END
        )) AS long_term_score
    FROM scored
),
signaled AS (
    SELECT
        *,
        CASE
            WHEN whale_buy_ratio::numeric > 0.60 AND bullish_ratio::numeric > 0.60 THEN 'ACCUMULATING'
            WHEN whale_buy_ratio::numeric < 0.40 OR bullish_ratio::numeric < 0.35 THEN 'DISTRIBUTING'
            ELSE 'NEUTRAL'
        END AS signal
    FROM bonused
),
final_ranked AS (
    SELECT *, ROW_NUMBER() OVER (ORDER BY long_term_score DESC) AS rank
    FROM signaled
)
SELECT
    '1d' AS timeframe,
    rank::INT,
    symbol_id,
    symbol_code,
    total_volume_quote::DECIMAL(30,12),
    total_num_trades::BIGINT,
    avg_taker_buy_ratio::DECIMAL(10,6),
    bullish_ratio::DECIMAL(10,6),
    volume_trend::DECIMAL(10,4),
    money_flow::DECIMAL(30,12),
    whale_buy_ratio::DECIMAL(10,6),
    long_term_score::DECIMAL(10,4),
    signal,
    NOW() AS computed_at
FROM final_ranked
WHERE rank <= 10;

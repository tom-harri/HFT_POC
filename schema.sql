-- =============================================================================
-- 1. RAW L2 ORDERBOOK – the foundation of everything (nanosecond granularity)
-- =============================================================================
CREATE TABLE l2_orderbook (
    ts                            TIMESTAMP,                         -- designated timestamp (ns UTC)
    asset_class                   SYMBOL CAPACITY 32 INDEX,          -- 'c' = spot crypto | 'cpf' = crypto perps | 'e' = equities | 'o' = options
    exchange                      SYMBOL CAPACITY 512 INDEX,         -- e.g. 'BIUS', 'BINA', 'BYBT', 'HYPE'
    asset                         SYMBOL CAPACITY 2048 INDEX,        -- e.g. 'BTC/USD', 'ETH/USDT', 'SOL-PERP'

    -- Top-of-book (always present)
    best_bid_price                DOUBLE,                            -- best bid price
    best_bid_qty                  DOUBLE,                            -- quantity at best bid
    best_ask_price                DOUBLE,                            -- best ask price
    best_ask_qty                  DOUBLE,                            -- quantity at best ask
    mid_price                     DOUBLE,                            -- (best_bid + best_ask) / 2

    -- Core 2025 edge metrics (pre-computed at ingest)
    micro_price                   DOUBLE,                            -- size-weighted average price across top 100 levels
    micro_price_deviation         DOUBLE,                            -- (micro_price - mid_price) / mid_price → strongest single predictor
    wvi_lambda015                 DOUBLE,                            -- weighted volume imbalance with λ=0.015 exponential decay
    orderbook_imbalance_top50     DOUBLE,                            -- (bid_vol_top50 - ask_vol_top50) / total_top50
    vwad_asym_10                  DOUBLE,                            -- VWAD$10_Bid - VWAD$10_Ask (in USD) → $10 notional asymmetry
    vwad_asym_50                  DOUBLE,                            -- same for $50 notional
    vwad_asym_200                 DOUBLE,                            -- same for $200 notional (captures whale walls)

    -- Depth & slippage metrics
    depth_usd_10bps_bid           DOUBLE,                            -- total USD available within +10 bps of best bid
    depth_usd_10bps_ask           DOUBLE,                            -- total USD available within -10 bps of best ask
    depth_usd_50bps_bid           DOUBLE,                            -- same but +50 bps (stronger signal in 2025)
    depth_usd_50bps_ask           DOUBLE,                            -- same but -50 bps
    price_impact_100k_bid         DOUBLE,                            -- expected % move if you sell $100k instantly (bid side)
    price_impact_100k_ask         DOUBLE,                            -- same for buying $100k (ask side)
    price_impact_500k_bid         DOUBLE,                            -- same for $500k → separates retail vs institutional liquidity
    price_impact_500k_ask         DOUBLE,

    -- Dynamic / delta metrics
    book_delta                    DOUBLE,                            -- total_bid_vol_100 - total_ask_vol_100
    book_delta_accel              DOUBLE,                            -- 2nd derivative of book_delta → breakout predictor
    bid_wall_price                DOUBLE,                            -- price level holding the largest cumulative bid notional
    ask_wall_price                DOUBLE,                            -- same for ask side
    bid_wall_velocity_tps         DOUBLE,                            -- ticks per second movement of bid wall
    ask_wall_velocity_tps         DOUBLE,                            -- same for ask wall

    -- Manipulation & hidden liquidity detection
    iceberg_score_bid             DOUBLE,                            -- top-20 refill ratio (higher → hidden buy orders)
    iceberg_score_ask             DOUBLE,
    spoof_score_bid               DOUBLE,                            -- fleeting large orders on bid side (last 1s / 10s)
    spoof_score_ask               DOUBLE,
    fleeting_order_ratio_bid      DOUBLE,                            -- % of bid volume that appeared <400ms ago
    fleeting_order_ratio_ask      DOUBLE,

    -- Flow toxicity & aggressiveness
    sweep_to_fill_ratio           DOUBLE,                            -- aggressive volume last 100ms / resting top-100 volume
    refill_latency_ms             DOUBLE,                            -- ms until ≥85% of eaten top-20 volume is restored
    apr_buy                       DOUBLE,                            -- aggressive passive ratio (buy side) last 80ms
    apr_sell                      DOUBLE,                            -- same for sell side
    flow_toxicity_index           DOUBLE,                            -- composite 0–1 toxicity score

    -- Additional proven 2025 alpha generators
    harmonic_depth_bid            DOUBLE,                            -- rewards concentrated bid liquidity
    harmonic_depth_ask            DOUBLE,
    effective_spread_bps          DOUBLE,                            -- effective spread across top 100 levels in basis points
    quote_flicker_hz              DOUBLE,                            -- cancellations + re-adds per second in top-10 levels
    top10_level_instability       DOUBLE,                            -- % of top-10 price levels that changed since last snapshot
    cumulative_notional_bid_1m    DOUBLE,                            -- total USD within -1% of mid price (deep support)
    cumulative_notional_ask_1m    DOUBLE,                            -- total USD within +1% of mid price

    -- Cross-venue metrics (NULL when only one venue)
    venue_count_same_asset        BYTE,                              -- how many venues have this asset right now
    global_best_bid               DOUBLE,                            -- best bid across ALL venues at this exact ns
    global_best_ask               DOUBLE,
    venue_rank_bid                BYTE,                              -- 1 = this venue has the global best bid
    venue_rank_ask                BYTE,
    cross_venue_mid_deviation_bps DOUBLE,                            -- (this_mid - global_mid) in bps → arb pressure

    -- Raw / future-proof storage
    levels_bid                    STRING,                            -- JSON array of [price, qty] for top 100 bids
    levels_ask                    STRING,                            -- JSON array of top 100 asks
    raw_message                   STRING,                            -- full original websocket message

    -- Metadata & latency
    sequence                      LONG,                              -- exchange sequence number (gap detection)
    received_ts                   TIMESTAMP,                         -- when YOUR machine received the message
    processing_latency_us         INT                                -- microseconds from receive → DB write
) TIMESTAMP(ts) PARTITION BY DAY WAL
  DEDUP UPSERT KEYS(ts, exchange, asset);


-- =============================================================================
-- 2. AGGRESSOR TRADE FEED
-- =============================================================================
CREATE TABLE l2_trades (
    ts                TIMESTAMP,                                       -- exchange timestamp (ns)
    asset_class       SYMBOL CAPACITY 32 INDEX,                        -- 'c','cpf','e','o'
    exchange          SYMBOL INDEX,
    asset             SYMBOL INDEX,
    trade_id          LONG,                                            -- exchange trade ID (numeric)
    price             DOUBLE,                                          -- execution price
    size              DOUBLE,                                          -- quantity (base currency)
    side              SYMBOL CAPACITY 8,                               -- 'buy' = taker bought, 'sell' = taker sold
    is_maker          BYTE,                                            -- 1 = maker order was hit (passive side)
    received_ts       TIMESTAMP                                        -- when your system received it
) TIMESTAMP(ts) PARTITION BY DAY WAL
  DEDUP UPSERT KEYS(ts, exchange, asset, trade_id);


-- =============================================================================
-- 3. YOUR ORDERS & FILLS 
-- =============================================================================
CREATE TABLE orders (
    order_id                LONG,                                        -- exchange's numeric orderId
    client_order_id         STRING,                                      -- your custom tag (UUID, text, strategy ID, etc.)
    ts_submitted            TIMESTAMP,                                   -- when YOUR system sent the order
    ts_exchange_received    TIMESTAMP,                                   -- exchange ACK timestamp (if provided)
    ts_first_fill           TIMESTAMP,                                   -- first fill timestamp
    ts_fully_filled         TIMESTAMP,                                   -- fully filled timestamp
    ts_cancelled            TIMESTAMP,                                   -- cancellation timestamp
    asset_class             SYMBOL CAPACITY 32 INDEX,
    exchange                SYMBOL INDEX,
    asset                   SYMBOL INDEX,
    side                    SYMBOL CAPACITY 8,                           -- 'buy' or 'sell'
    type                    SYMBOL CAPACITY 16,                          -- 'limit','market','post-only', etc.
    price                   DOUBLE,
    size                    DOUBLE,                                      -- original order size
    filled_size             DOUBLE,                                      -- cumulative filled size
    status                  SYMBOL CAPACITY 16,                          -- 'new','partial','filled','cancelled','rejected'
    latency_gateway_us      INT,                                         -- your machine → exchange gateway (µs)
    latency_fill_us         INT                                          -- ts_submitted → ts_first_fill (µs)
) TIMESTAMP(ts_submitted) PARTITION BY DAY WAL;


-- =============================================================================
-- 4. NANOSCOND-LEVEL PnL & EXPOSURE
-- =============================================================================
CREATE TABLE pnl_ticks (
    ts                TIMESTAMP,                                         -- timestamp of this snapshot
    asset_class       SYMBOL CAPACITY 32 INDEX,
    asset             SYMBOL INDEX,
    position          DOUBLE,                                            -- signed position in base currency
    unrealized_pnl    DOUBLE,                                            -- current mark-to-market PnL (USD)
    realized_pnl      DOUBLE,                                            -- cumulative realized PnL today (USD)
    total_pnl         DOUBLE,                                            -- unrealized + realized
    mid_price         DOUBLE,
    exposure_usd      DOUBLE,                                            -- |position| × mid_price
    margin_used       DOUBLE                                             -- for perps/futures
) TIMESTAMP(ts) PARTITION BY HOUR WAL;


-- =============================================================================
-- 5. LIVE RISK METRICS (auto-refreshed every minute)
-- =============================================================================
CREATE TABLE risk_live (
    ts                TIMESTAMP,
    asset_class       SYMBOL CAPACITY 32 INDEX,
    window            SYMBOL CAPACITY 32,                                -- '1h','24h','7d','30d','all'
    sharpe            DOUBLE,                                            -- annualized Sharpe
    sortino           DOUBLE,                                            -- annualized Sortino
    calmar            DOUBLE,                                            -- Calmar ratio
    max_drawdown      DOUBLE,                                            -- peak-to-trough drawdown %
    sterling_ratio    DOUBLE,                                            -- return / average drawdown
    omega_ratio       DOUBLE,
    win_rate          DOUBLE,
    profit_factor     DOUBLE,
    total_trades      LONG,
    cumulative_pnl    DOUBLE
) TIMESTAMP(ts) PARTITION BY DAY WAL;


-- =============================================================================
-- 6. PER-TRADE PERFORMANCE LOG 
-- =============================================================================
CREATE TABLE trade_log (
    trade_id          LONG,                                              -- internal trade ID (not exchange)
    entry_ts          TIMESTAMP,
    exit_ts           TIMESTAMP,
    asset_class       SYMBOL CAPACITY 32 INDEX,
    asset             SYMBOL INDEX,
    side              SYMBOL CAPACITY 8,
    entry_price       DOUBLE,
    exit_price        DOUBLE,
    size              DOUBLE,
    pnl_usd           DOUBLE,
    pnl_bps           DOUBLE,                                            -- basis points return
    duration_ms       INT,
    mfe_bps           DOUBLE,                                            -- max favorable excursion
    mae_bps           DOUBLE,                                            -- max adverse excursion
    reason            STRING,                                            -- 'target','stop','signal','eod','timeout'
    latency_entry_us  INT,
    latency_exit_us   INT
) TIMESTAMP(entry_ts) PARTITION BY DAY;


-- =============================================================================
-- 7. DAILY PERFORMANCE SUMMARY 
-- =============================================================================
CREATE TABLE performance_daily (
    day               DATE,
    asset_class       SYMBOL CAPACITY 32 INDEX,
    asset             SYMBOL INDEX,
    pnl_usd           DOUBLE,
    pnl_pct           DOUBLE,
    sharpe_daily      DOUBLE,
    sortino_daily     DOUBLE,
    win_rate          DOUBLE,
    trades            LONG,
    volume_usd        DOUBLE
) TIMESTAMP(day) PARTITION BY MONTH;


-- =============================================================================
-- 8. SYSTEM HEARTBEAT & LATENCY (proof of tick-to-trade)
-- =============================================================================
CREATE TABLE system_heartbeat (
    ts                  TIMESTAMP,
    component           SYMBOL CAPACITY 64,                              -- 'feeder','strategy','risk','gateway'
    latency_us          INT,                                             -- last loop duration
    messages_per_sec    LONG,
    orders_per_sec      LONG,
    cpu_pct             DOUBLE,
    ram_gb              DOUBLE,
    network_rtt_us      INT                                              -- round-trip to exchange
) TIMESTAMP(ts) PARTITION BY HOUR WAL;


-- =============================================================================
-- 9. ML-READY DAILY FEATURES (for showing models)
-- =============================================================================
CREATE TABLE l2_features_daily AS (
    SELECT
        date_trunc('day', ts) AS day,
        asset_class,
        asset,
        avg(micro_price_deviation)          AS mpd_avg,
        percentile(micro_price_deviation,0.95) AS mpd_p95,
        avg(wvi_lambda015)                  AS wvi_avg,
        avg(vwad_asym_50)                   AS vwad50_avg,
        avg(price_impact_500k_bid)          AS impact500k_avg,
        avg(depth_usd_50bps_bid)            AS depth50bps_avg,
        avg(quote_flicker_hz)               AS flicker_avg,
        stddev(mid_price)                   AS vol_1d,
        sin(2*3.1415926535*hour(ts)/24)     AS tod_sin,
        cos(2*3.1415926535*hour(ts)/24)     AS tod_cos
    FROM l2_orderbook
    SAMPLE BY 1d ALIGN TO CALENDAR
) TIMESTAMP(day) PARTITION BY MONTH;


-- =============================================================================
-- 10. PORTFOLIO EQUITY CURVE 
-- =============================================================================
CREATE TABLE equity_curve (
    ts                  TIMESTAMP,
    asset_class         SYMBOL CAPACITY 32 INDEX,
    total_equity_usd    DOUBLE,                                          -- total account equity at this moment
    daily_pnl           DOUBLE,
    drawdown_pct        DOUBLE,                                          -- current drawdown from peak
    peak_equity         DOUBLE                                          -- all-time high equity
) TIMESTAMP(ts) PARTITION BY DAY WAL;
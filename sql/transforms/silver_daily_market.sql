WITH deduped_prices AS (
    SELECT
        UPPER(TRIM(ticker)) AS ticker,
        trade_date,
        open,
        high,
        low,
        close,
        volume,
        ingested_at
    FROM bronze_stock_prices
    WHERE close > 0 AND volume >= 0
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY UPPER(TRIM(ticker)), trade_date
        ORDER BY ingested_at DESC
    ) = 1
),
deduped_macro AS (
    SELECT
        observation_date,
        value AS treasury_10y_yield
    FROM bronze_macro_rates
    WHERE series_id = 'DGS10'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY observation_date
        ORDER BY ingested_at DESC
    ) = 1
),
joined AS (
    SELECT
        p.ticker,
        p.trade_date,
        p.open,
        p.high,
        p.low,
        p.close,
        p.volume,
        ROUND(
            (p.close - LAG(p.close) OVER (PARTITION BY p.ticker ORDER BY p.trade_date))
            / NULLIF(LAG(p.close) OVER (PARTITION BY p.ticker ORDER BY p.trade_date), 0) * 100,
            4
        ) AS daily_return_pct,
        LAST_VALUE(m.treasury_10y_yield IGNORE NULLS) OVER (
            PARTITION BY p.ticker
            ORDER BY p.trade_date
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS treasury_10y_yield,
        d.company_name,
        d.sector,
        d.industry,
        CURRENT_TIMESTAMP AS updated_at
    FROM deduped_prices p
    LEFT JOIN deduped_macro m
        ON p.trade_date = m.observation_date
    -- Point-in-time (SCD2): the dim version valid on the trade date.
    -- valid_*_date are UTC dates prepared in silver_transform.py; valid_to is exclusive.
    LEFT JOIN silver_dim_ticker d
        ON p.ticker = d.ticker
       AND p.trade_date >= d.valid_from_date
       AND (d.valid_to_date IS NULL OR p.trade_date < d.valid_to_date)
)
SELECT * FROM joined
ORDER BY ticker, trade_date;
-- models/user_features_realtime.sql

{{ config(materialized='table') }}

WITH transactions AS (
    SELECT
        *,
        -- CORRECTED LINE:
        -- Add the "Time" (in seconds) to a fixed epoch timestamp.
        ('1970-01-01'::timestamp + "Time" * interval '1 second') AS transaction_ts
    FROM public.raw_transactions
),

feature_calculations AS (
    SELECT
        "Class" AS user_id, -- Using 'Class' as a proxy for user_id for this example
        transaction_ts,

        -- Advanced SQL: Window functions to calculate features over a time range
        COUNT("Time") OVER (
            PARTITION BY "Class"
            ORDER BY EXTRACT(EPOCH FROM transaction_ts)
            RANGE BETWEEN 1800 PRECEDING AND CURRENT ROW
        ) AS user_tx_count_30m,

        AVG("Amount") OVER (
            PARTITION BY "Class"
            ORDER BY EXTRACT(EPOCH FROM transaction_ts)
            RANGE BETWEEN 3600 PRECEDING AND CURRENT ROW
        ) AS user_avg_amount_1h,

        EXTRACT(EPOCH FROM (transaction_ts - LAG(transaction_ts, 1, transaction_ts) OVER (
            PARTITION BY "Class" ORDER BY transaction_ts
        ))) AS time_since_last_tx_seconds

    FROM transactions
)

-- Select the most recent set of features for each user
SELECT DISTINCT ON (user_id)
    user_id,
    user_tx_count_30m,
    user_avg_amount_1h,
    time_since_last_tx_seconds
FROM feature_calculations
ORDER BY user_id, transaction_ts DESC
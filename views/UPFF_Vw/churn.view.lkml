view: churn {
  derived_table: {
    sql:
        WITH cfg AS (
    SELECT report_date
    FROM ${configg.SQL_TABLE_NAME}
),
backfill_cfg as (
  SELECT report_date from ${config_backfill.SQL_TABLE_NAME}
),

 vimeo_cancel_events AS (
    SELECT
        user_id,
        timestamp AS event_timestamp,
        subscription_frequency AS billing_period,
        platform
    FROM vimeo_ott_webhook.customer_product_expired
    where platform not in ('web','api')

    UNION ALL

    SELECT
        user_id,
        timestamp AS event_timestamp,
        subscription_frequency AS billing_period,
        platform
    FROM vimeo_ott_webhook.customer_product_disabled
    where platform not in ('web','api')
    and last_payment_date is not null
),

non_web_cancelled AS (
    SELECT
        d.event_timestamp::DATE AS report_date,
        d.user_id::VARCHAR AS user_id,
        d.billing_period,
        d.platform,
        'voluntary' as churn_type
    FROM vimeo_cancel_events AS d
    LEFT JOIN vimeo_ott_webhook.customer_product_created AS c
        ON c.user_id = d.user_id
       AND c.timestamp >= DATEADD(hour, -1, d.event_timestamp)
       AND c.timestamp < d.event_timestamp
    WHERE c.user_id IS NULL
),

chargebee_cancelled AS (
    SELECT
        event_date_plus18::DATE AS report_date,
        subscription_id::VARCHAR AS user_id,
        billing_period,
        'web' AS platform,
        churn_type
    FROM ${churn_web.SQL_TABLE_NAME}
    WHERE secs_since_activation > 10000
      AND is_up
      --AND event_date_utc >= (select * from backfill_cfg)

    UNION ALL

    SELECT
        DATE(DATEADD(hour, 18, timestamp)) AS report_date,
        content_subscription_id::VARCHAR AS user_id,
        CASE
            WHEN content_subscription_billing_period_unit = 'month' THEN 'monthly'
            ELSE 'yearly'
        END AS billing_period,
        'web' AS platform,
        'paused' as churn_type
    FROM chargebee_webhook_events.subscription_paused
    WHERE content_subscription_subscription_items LIKE '%UP%'
      --AND DATE(timestamp) >= (select * from backfill_cfg)
),

all_cancelled AS (
    SELECT report_date, user_id, billing_period, platform,churn_type
    FROM non_web_cancelled

    UNION ALL

    SELECT report_date, user_id, billing_period, platform,churn_type
    FROM chargebee_cancelled
),

result AS (
    SELECT
        report_date,
        billing_period,
        platform,
        churn_type,
        COUNT(DISTINCT user_id) AS user_count
    FROM all_cancelled
    WHERE billing_period IN ('monthly', 'yearly')
    GROUP BY 1,2,3,4
),

-- Create a yearly row wherever either billing period has activity.
yearly_backbone AS (
    SELECT DISTINCT
        report_date,
        platform,
        churn_type
    FROM result
)

SELECT
    CASE
        WHEN report_date BETWEEN DATE '2026-01-10' AND DATE '2026-01-12' THEN 64
        WHEN report_date BETWEEN DATE '2026-01-21' AND DATE '2026-01-25' THEN 200
        ELSE user_count
    END AS user_count,
    report_date,
    billing_period,
    platform,
    churn_type
FROM result
WHERE billing_period = 'monthly'

UNION ALL

SELECT
    CASE
        WHEN b.platform = 'android'
         AND b.report_date BETWEEN DATE '2026-01-10' AND DATE '2026-01-12' THEN 5
        WHEN b.platform = 'android_tv'
         AND b.report_date BETWEEN DATE '2026-01-10' AND DATE '2026-01-12' THEN 1
        WHEN b.platform = 'roku'
         AND b.report_date BETWEEN DATE '2026-01-21' AND DATE '2026-01-25' THEN 13
        ELSE COALESCE(y.user_count, 0)
    END AS user_count,
    b.report_date,
    'yearly' AS billing_period,
    b.platform,
    b.churn_type
FROM yearly_backbone AS b
LEFT JOIN result AS y
    ON y.report_date = b.report_date
   AND y.platform = b.platform
   AND y.billing_period = 'yearly'
   AND (
       y.churn_type = b.churn_type
       OR (y.churn_type IS NULL AND b.churn_type IS NULL)
   )




      ;;
  }

  dimension: user_count {
    type: number
    sql: ${TABLE}.user_count ;;
  }

  dimension: platform{
    type: string
    sql: ${TABLE}.platform ;;
  }

  dimension: churn_type{
    type: string
    sql: ${TABLE}.churn_type ;;
  }


  dimension: report_date {
    type: date
    sql: ${TABLE}.report_date ;;
  }

  dimension: billing_period{
    type: string
    sql: ${TABLE}.billing_period ;;
  }

  measure: churn_count {
    type: sum
    sql: ${TABLE}.user_count ;;
  }
  }

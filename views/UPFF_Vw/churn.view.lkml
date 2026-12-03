view: churn {
  derived_table: {
    sql:
        WITH cfg AS (
    SELECT report_date
    FROM ${configg.SQL_TABLE_NAME}
),

v2_table AS (
    SELECT *
    FROM ${UPFF_analytics_Vw_v2.SQL_TABLE_NAME}
    WHERE report_date >= (SELECT MAX(report_date) FROM cfg)
),

-- -----------------------------
-- Base datasets (unchanged)
-- -----------------------------
non_web_user AS (
    SELECT
        report_date,
        user_id,
        billing_period,
        platform
    FROM v2_table
    WHERE platform != 'Chargebee'
),

non_web_cancelled AS (
    SELECT distinct
        DATE("timestamp") AS report_date,
        CAST(user_id AS VARCHAR) AS user_id,
        subscription_frequency as billing_period,
        platform
    FROM vimeo_ott_webhook.customer_product_expired
    WHERE DATE("timestamp") >= (SELECT MAX(report_date) FROM cfg)
    and subscription_frequency != 'custom'
),

non_web_cancelled2 AS (
    SELECT
        report_date,
        user_id,
        billing_period,
        platform
    FROM non_web_cancelled

    UNION ALL

    SELECT distinct
        DATE(timestamp) AS report_date,
        user_id,
        subscription_frequency AS billing_period,
        platform
    FROM vimeo_ott_webhook.customer_product_disabled
    WHERE platform not in ('ios','roku','api','web') and subscription_frequency != 'custom'
),

chargebee_cancelled AS (
    SELECT
    subscription_id AS user_id,
    billing_period,
    event_date_plus18 AS report_date,
    churn_type,
    'web' AS platform
  FROM ${churn_web.SQL_TABLE_NAME}
  WHERE
    secs_since_activation > 10000
    AND is_up
    AND event_date_utc >= (SELECT MAX(report_date) FROM cfg)

    UNION ALL

    SELECT
        content_subscription_id::VARCHAR AS user_id,
        CASE
            WHEN content_subscription_billing_period_unit = 'month' THEN 'monthly'
            ELSE 'yearly'
        END AS billing_period,
        DATE(DATEADD(HOUR, +18, timestamp))      AS report_date,
        'paused' as churn_type,
        'web' AS platform
    FROM chargebee_webhook_events.subscription_paused
    WHERE content_subscription_subscription_items LIKE '%UP%'
        AND DATE(timestamp) >= (SELECT MAX(report_date) FROM cfg)
),

-- -----------------------------
-- Aggregate churn
-- -----------------------------
result AS (
    SELECT
        COUNT(DISTINCT user_id) AS user_count,
        report_date,
        billing_period,
        'voluntary' as churn_type,
        platform
    FROM non_web_cancelled2
    GROUP BY 2,3,4,5

    UNION ALL

    SELECT
        COUNT(DISTINCT user_id) AS user_count,
        report_date,
        billing_period,
        churn_type,
        platform
    FROM chargebee_cancelled
    GROUP BY 2,3,4,5
),

-- -----------------------------
-- Split monthly / yearly
-- -----------------------------
monthly AS (
    SELECT *
    FROM result
    WHERE billing_period = 'monthly'
),

yearly AS (
    SELECT *
    FROM result
    WHERE billing_period = 'yearly'
)

-- -----------------------------
-- Final output
-- -----------------------------
-- monthly stays as-is
SELECT
    CASE
        WHEN billing_period = 'monthly' AND report_date BETWEEN '2026-01-10' AND '2026-01-12' THEN 64
        WHEN billing_period = 'monthly' AND report_date BETWEEN '2026-01-21' AND '2026-01-25' THEN 200
        ELSE user_count
    END AS user_count,
    report_date,
    billing_period,
    churn_type,
    platform
FROM monthly

UNION ALL

-- yearly filled from monthly backbone
SELECT
    CASE
        WHEN platform = 'android' AND report_date BETWEEN '2026-01-10' AND '2026-01-12' THEN 5
        WHEN platform = 'android_tv' AND report_date BETWEEN '2026-01-10' AND '2026-01-12' THEN 1
        WHEN platform = 'roku' AND report_date BETWEEN '2026-01-21' AND '2026-01-25' THEN 13
        ELSE COALESCE(user_count, 0)
    END AS user_count,
    report_date,
    billing_period,
    churn_type,
    platform
FROM yearly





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

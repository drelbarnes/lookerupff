view: sub_count_upff {
  derived_table: {


    sql:
    ,backfill_cfg as (
  SELECT report_date from ${config_backfill.SQL_TABLE_NAME}
  )
-- calculate
   ,live_counts AS (
    SELECT
        COUNT(DISTINCT user_id) AS user_count,
        CAST(report_date AS DATE) AS report_date,
        CASE
            WHEN platform = 'Chargebee' THEN 'web'
            ELSE platform
        END AS platform,
        billing_period
    FROM ${UPFF_analytics_Vw_v2.SQL_TABLE_NAME}
    WHERE status IN ('active', 'non_renewing', 'enabled')
      AND report_date >= (select * from backfill_cfg)
      AND platform <> 'ios'
    GROUP BY 2, 3, 4
),
recent_dates AS (
    SELECT CURRENT_DATE - 1 AS report_date
    UNION
    SELECT report_date
    FROM live_counts
),
fallback_counts AS (
    SELECT
        h.user_count,
        d.report_date,
        h.platform,
        h.billing_period
    FROM ${paid_sub_count.SQL_TABLE_NAME} AS h
    CROSS JOIN recent_dates AS d
    WHERE h.report_date = CURRENT_DATE - 2
      AND h.platform <> 'ios'
),
all_rows AS (
    SELECT
        CASE
            WHEN COALESCE(l.user_count, 0) = 0 AND f.user_count IS NOT NULL
                THEN f.user_count
            WHEN l.platform = 'roku' AND l.billing_period = 'monthly'
                THEN l.user_count + 6700
            WHEN l.platform = 'roku' AND l.billing_period = 'yearly'
                THEN l.user_count + 2300
            ELSE l.user_count
        END AS user_count,
        COALESCE(l.report_date, f.report_date) AS report_date,
        COALESCE(l.platform, f.platform) AS platform,
        COALESCE(l.billing_period, f.billing_period) AS billing_period,
        'active'::VARCHAR AS status
    FROM live_counts AS l
    FULL OUTER JOIN fallback_counts AS f
        ON l.report_date = f.report_date
       AND l.platform = f.platform
       AND (
           l.billing_period = f.billing_period
           OR (l.billing_period IS NULL AND f.billing_period IS NULL)
       )

    UNION ALL

    SELECT
        paid_subscribers AS user_count,
        report_date,
        'ios' AS platform,
        billing_period,
        'active'::VARCHAR AS status
    FROM ${ios.SQL_TABLE_NAME}
    WHERE report_date >= (select * from backfill_cfg)

    UNION ALL

    SELECT
        user_count,
        report_date,
        platform,
        billing_period,
        'active'::VARCHAR AS status
    FROM ${paid_sub_count.SQL_TABLE_NAME}
    WHERE report_date < (select * from backfill_cfg)
)
SELECT
    CAST(user_count AS BIGINT) AS user_count,
    CAST(report_date AS DATE) AS report_date,
    CAST(platform AS VARCHAR) AS platform,
    CAST(billing_period AS VARCHAR) AS billing_period,
    CAST(status AS VARCHAR) AS status,
    'AzZmVjUuQo25N2MFb'::VARCHAR AS user_id
FROM all_rows;


      ;;
    sql_trigger_value:
    SELECT TO_CHAR(
    sql_trigger_value: SELECT TO_CHAR(DATEADD(minute, -610, GETDATE()), 'YYYY-MM-DD');;


    distribution: "report_date"
    sortkeys: ["report_date"]
  }


  dimension: date {
    type: date
    datatype: date
    convert_tz: no
    sql: ${TABLE}.report_date ;;
  }

  dimension_group: report_date {
    type: time
    timeframes: [date, week, month]
    datatype: date
    convert_tz: no
    sql: ${TABLE}.report_date ;;
  }

  dimension: billing_period {
    type: string
    sql: ${TABLE}.billing_period ;;
  }

  dimension: user_count {
    type: number
    sql: ${TABLE}.user_count ;;
  }

  dimension: user_id {
    type: string
    tags: ["user_id"]
    sql: ${TABLE}.user_id ;;
  }

  dimension: status {
    type: string
    sql: ${TABLE}.status ;;
  }

  dimension: platform {
    type: string
    sql: ${TABLE}.platform ;;
  }

  measure: total_paying {
    type: sum
    filters: [status: "active"]
    sql: ${TABLE}.user_count ;;
  }

  measure: total_free_trials {
    type: sum
    filters: [status: "in_trial"]
    sql: ${TABLE}.user_count ;;
  }

  measure: dunning_sum {
    type: sum
    filters: [status: "dunning_gained"]
    sql: ${TABLE}.user_count ;;
  }

  measure: total_dunning_paid {
    type: sum
    filters: [status: "dunning_paid"]
    sql: ${TABLE}.user_count ;;
  }

  measure: total_dunning_cancelled {
    type: sum
    filters: [status: "dunning_cancelled"]
    sql: ${TABLE}.user_count ;;
  }
}

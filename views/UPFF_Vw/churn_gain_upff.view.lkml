view: churn_gain_upff {
  derived_table: {


    sql:
    , backfill_cfg as (
  SELECT report_date from ${config_backfill.SQL_TABLE_NAME}
),


    result as (
      SELECT
        CAST(user_count     AS BIGINT)  AS user_count,
        CAST(report_date    AS DATE)    AS report_date,
        CAST(billing_period AS VARCHAR) AS billing_period,
        CAST(status         AS VARCHAR) AS status,
        CAST(platform       AS VARCHAR) AS platform
      FROM (

      SELECT
      SUM(user_count) AS user_count,
      report_date,
      billing_period,
      status,
      platform
      FROM (

      SELECT
        user_count
        ,report_date
        ,billing_period
        ,platform
        ,'churn' as status
      From ${churn.SQL_TABLE_NAME}
      WHERE churn_type = 'voluntary'

      UNION ALL
      SELECT
        user_count
        ,report_date
        ,billing_period
        ,platform
        ,'paused' as status
      From ${churn.SQL_TABLE_NAME}
      WHERE churn_type = 'paused'

      UNION ALL
      SELECT
        user_count
        ,report_date
        ,billing_period
        ,platform
        ,churn_type as status
      From ${churn.SQL_TABLE_NAME}
      WHERE churn_type = 'dunning'

      UNION ALL
      SELECT
        COUNT(distinct user_id) as user_count
        ,report_date
        ,billing_period
        ,platform
        ,'reacquisition' as status
      From ${vimeo.SQL_TABLE_NAME}
      GROUP BY 2,3,4,5

      UNION ALL
      SELECT
        COUNT(distinct user_id) as user_count
        ,report_date
        ,billing_period
        ,CASE WHEN platform like '%web%' THEN 'web' ELSE platform END AS platform
        ,'new_paid' as status
      From ${free_trials.SQL_TABLE_NAME}
      where report_date >= '2026-09-09'
      GROUP BY 2,3,4,5

/*
      SELECT user_count, report_date, billing_period, platform, 'churn'::VARCHAR AS status
      FROM (
      SELECT COUNT(DISTINCT user_id) AS user_count, report_date, billing_period, platform
      FROM (
      SELECT
      content_subscription_id::VARCHAR         AS user_id,
      CASE
      WHEN content_subscription_billing_period_unit = 'month' THEN 'monthly'::VARCHAR
      ELSE 'yearly'::VARCHAR
      END                                      AS billing_period,
      DATE(DATEADD(HOUR, +18, timestamp))      AS report_date,
      'web'::VARCHAR                           AS platform
      FROM chargebee_webhook_events.subscription_cancelled
      WHERE (
      content_subscription_cancel_reason_code NOT IN (
      'Not Paid', 'No Card', 'Fraud Review Failed',
      'Non Compliant EU Customer', 'Tax Calculation Failed',
      'Currency incompatible with Gateway', 'Non Compliant Customer'
      )
      OR content_subscription_cancel_reason_code IS NULL
      )
      AND content_subscription_activated_at IS NOT NULL
      AND content_subscription_subscription_items LIKE '%UP%'
      AND date(timestamp) >= (select * from backfill_cfg)


      UNION ALL

      SELECT
      a.user_id,
      b.billing_period,
      a.report_date,
      b.platform
      FROM (
      SELECT DATE("timestamp") AS report_date, CAST(user_id AS VARCHAR) AS user_id
      FROM vimeo_ott_webhook.customer_product_expired
      where date(timestamp) >= (select * from backfill_cfg)
      ) a
      LEFT JOIN (
      SELECT report_date, user_id, billing_period, platform
      FROM UPFF_analytics_Vw_v2.SQL_TABLE_NAME}
      WHERE platform != 'Chargebee'
      and report_date >= (select * from backfill_cfg)
      ) b
      ON a.report_date = b.report_date AND a.user_id = b.user_id
      ) churn_src
      GROUP BY 2, 3, 4
      ) cancelled_user_count

      UNION ALL

      SELECT user_count, report_date, billing_period, platform, 'paused'::VARCHAR AS status
      FROM (
      SELECT COUNT(DISTINCT user_id) AS user_count, report_date, billing_period, platform
      FROM (
      SELECT
      DATE(DATEADD(HOUR, +18, timestamp))      AS report_date,
      content_subscription_id::VARCHAR         AS user_id,
      CASE
      WHEN content_subscription_billing_period_unit = 'month' THEN 'monthly'::VARCHAR
      ELSE 'yearly'::VARCHAR
      END                                      AS billing_period,
      'web'::VARCHAR                           AS platform
      FROM chargebee_webhook_events.subscription_paused
      WHERE content_subscription_subscription_items LIKE '%UP%'
      AND date(timestamp) >= (select * from backfill_cfg)
      ) paused_pre
      GROUP BY 2, 3, 4
      ) paused_count

      */

      UNION ALL

      SELECT user_count, report_date, billing_period, platform, 'converted'::VARCHAR AS status
      FROM (
      SELECT COUNT(DISTINCT user_id) AS user_count, report_date, billing_period, platform
      FROM (
      SELECT
      DATE(received_at)                        AS report_date,
      content_subscription_id::VARCHAR         AS user_id,
      CASE
      WHEN content_subscription_billing_period_unit = 'month' THEN 'monthly'::VARCHAR
      ELSE 'yearly'::VARCHAR
      END                                      AS billing_period,
      'web'::VARCHAR                           AS platform
      FROM chargebee_webhook_events.subscription_activated
      WHERE content_subscription_subscription_items LIKE '%UP%'
      and (content_subscription_activated_at-content_subscription_created_at)<864000
      AND date(timestamp) >= (select * from backfill_cfg)

      UNION ALL

      SELECT
        date(timestamp) as report_date
        ,user_id
        ,subscription_frequency as billing_period
        ,platform
      FROM vimeo_ott_webhook.customer_product_free_trial_converted
      ) conversion_src
      GROUP BY 2, 3, 4
      ) conversion_count




/*
      SELECT user_count, report_date, billing_period, platform, 'reacquisition'::VARCHAR AS status
      FROM (
      SELECT COUNT(DISTINCT user_id) AS user_count, report_date, billing_period, platform
      FROM (
      SELECT
      DATE(DATEADD(HOUR, +18, timestamp))      AS report_date,
      content_subscription_id::VARCHAR         AS user_id,
      CASE
      WHEN content_subscription_billing_period_unit = 'month' THEN 'monthly'::VARCHAR
      ELSE 'yearly'::VARCHAR
      END                                      AS billing_period,
      'web'::VARCHAR                           AS platform
      FROM chargebee_webhook_events.subscription_reactivated
      WHERE content_subscription_subscription_items LIKE '%UP%'
      and content_subscription_status != 'in_trial'
      AND  DATE(DATEADD(HOUR, +18, timestamp)) >= (select * from backfill_cfg)

      UNION ALL

      SELECT
      DATE(DATEADD(HOUR, +18, timestamp))      AS report_date,
      content_subscription_id::VARCHAR         AS user_id,
      CASE
      WHEN content_subscription_billing_period_unit = 'month' THEN 'monthly'::VARCHAR
      ELSE 'yearly'::VARCHAR
      END                                      AS billing_period,
      'web'::VARCHAR                           AS platform
      FROM chargebee_webhook_events.subscription_resumed
      WHERE content_subscription_subscription_items LIKE '%UP%'
      AND  DATE(DATEADD(HOUR, +18, timestamp)) >= (select * from backfill_cfg)

      UNION ALL

      */
/*
      SELECT
      b.report_date,
      b.user_id,
      b.billing_period,
      a.platform
      FROM (
      SELECT report_date, user_id, billing_period, platform
      FROM {UPFF_analytics_Vw_v2.SQL_TABLE_NAME}
      WHERE platform != 'Chargebee'
      ) a
      RIGHT JOIN (
      SELECT DISTINCT
      CAST(customer_id AS VARCHAR)     AS user_id,
      subscription_frequency::VARCHAR  AS billing_period,
      event_type::VARCHAR              AS event_type,
      DATE(event_occurred_at)          AS report_date
      FROM customers.new_customers
      WHERE subscription_frequency != 'custom'
      ) b
      ON a.report_date = b.report_date AND a.user_id = b.user_id
      WHERE b.event_type = 'Direct to Paid' */
      /*
      select
      report_date,
        user_id,
        subscription_frequency as billing_period,
        platform
    from (
        select
            user_id,
            subscription_frequency,
            platform,
            DATE(DATEADD(HOUR, -4, timestamp)) AS report_date,
            created_at,
            row_number() over (
                partition by user_id
                order by report_date
            ) as rn
        from vimeo_ott_webhook.customer_product_created
          --and date(timestamp) = date(created_at)
    )
    where rn != 1 and platform not in ( 'api','web') and billing_period != 'custom'
      ) reacq_src
      GROUP BY 2, 3, 4
      ) re_acquisition_count
      */

/*
      UNION ALL

      SELECT user_count, report_date, billing_period, platform, 'dunning'::VARCHAR AS status
      FROM (
      SELECT COUNT(DISTINCT user_id) AS user_count, report_date, billing_period, platform
      FROM (
      SELECT
      content_subscription_id::VARCHAR         AS user_id,
      CASE
      WHEN content_subscription_billing_period_unit = 'month' THEN 'monthly'::VARCHAR
      ELSE 'yearly'::VARCHAR
      END                                      AS billing_period,
      DATE(DATEADD(HOUR, +18, timestamp))      AS report_date,
      'web'::VARCHAR                           AS platform
      FROM chargebee_webhook_events.subscription_cancelled
      WHERE content_subscription_cancel_reason_code IN (
      'Not Paid', 'No Card', 'Fraud Review Failed',
      'Non Compliant EU Customer', 'Tax Calculation Failed',
      'Currency incompatible with Gateway', 'Non Compliant Customer'
      )
      AND (content_subscription_cancelled_at - content_subscription_activated_at) > 10000
      AND content_subscription_subscription_items LIKE '%UP%'
      AND date(timestamp) >= (select * from backfill_cfg)
      ) dunning_pre
      GROUP BY 2, 3, 4
      ) dunning_count
*/
/*
      SELECT user_count, report_date, billing_period, platform, 'new_paid'::VARCHAR AS status
      FROM (
      SELECT COUNT(DISTINCT user_id) AS user_count, report_date, billing_period, platform
      FROM (
      SELECT
        content_subscription_id as user_id
        ,CASE
        WHEN content_subscription_billing_period_unit ='month' THEN 'monthly'
        ELSE 'yearly'
        END AS billing_period
        ,'web' as platform
        ,date(DATEADD(HOUR, -4, received_at)) as report_date
        FROM chargebee_webhook_events.subscription_created
        WHERE content_subscription_subscription_items like '%UP%'
        AND  DATE(DATEADD(HOUR, -4, timestamp)) >= (select * from backfill_cfg)

UNION ALL
    select
        user_id,
        subscription_frequency as billing_period,
        platform,
       report_date
    from (
        select
            user_id,
            subscription_frequency,
            platform,
            DATE(DATEADD(HOUR, -4, timestamp)) as report_date,
            created_at,
            row_number() over (
                partition by user_id
                order by report_date
            ) as rn
        from vimeo_ott_webhook.customer_product_created

          --and date(timestamp) = date(created_at)
    )
    where rn = 1 and platform not in ( 'api','web') and billing_period != 'custom'

      ) new_paid_pre
      GROUP BY 2, 3, 4
      ) new_paid_count
*/
      ) result
      GROUP BY 2, 3, 4, 5



      ) all_rows
      where report_date >= (select * from backfill_cfg)

      UNION ALL

      SELECT
      CAST(rolling_30_day_unique_user_count_monthly AS BIGINT) AS user_count,
      CAST(report_date AS DATE)    AS report_date,
      'monthly'::VARCHAR           AS billing_period,
      'rolling_churn'::VARCHAR     AS status,
      CAST(platform AS VARCHAR)    AS platform
      FROM ${rolling_platform.SQL_TABLE_NAME}

      UNION ALL

      SELECT
      CAST(total_rolling_monthly AS BIGINT) AS user_count,
      CAST(report_date AS DATE)    AS report_date,
      'monthly'::VARCHAR           AS billing_period,
      'rolling_total'::VARCHAR     AS status,
      CAST(platform AS VARCHAR)    AS platform
      FROM ${rolling_platform.SQL_TABLE_NAME}

      UNION ALL

      SELECT
      CAST(rolling_30_day_unique_user_count_yearly AS BIGINT) AS user_count,
      CAST(report_date AS DATE)    AS report_date,
      'yearly'::VARCHAR            AS billing_period,
      'rolling_churn'::VARCHAR     AS status,
      CAST(platform AS VARCHAR)    AS platform
      FROM ${rolling_platform.SQL_TABLE_NAME}

      UNION ALL

      SELECT
      CAST(total_rolling_yearly AS BIGINT) AS user_count,
      CAST(report_date AS DATE)    AS report_date,
      'yearly'::VARCHAR            AS billing_period,
      'rolling_total'::VARCHAR     AS status,
      CAST(platform AS VARCHAR)    AS platform
      FROM ${rolling_platform.SQL_TABLE_NAME}

      UNION ALL
      SELECT
        user_count,
        churn_gain_report_date_date as report_date,
        billing_period,
        status,
        platform
      FROM ${churn_gain_historical.SQL_TABLE_NAME}
      WHERE report_date < (select * from backfill_cfg))

    select * from result
      ;;
    sql_trigger_value:
    SELECT TO_CHAR(
sql_trigger_value: SELECT TO_CHAR(DATEADD(minute, -771, GETDATE()), 'YYYY-MM-DD') ;;
    distribution: "report_date"
    sortkeys: ["report_date"]
    }

  dimension: user_id {
    type: number
    tags: ["user_id"]
    sql: 1 ;;
  }

  dimension: date {
    type: date
    sql: ${TABLE}.report_date ;;
  }

  dimension_group: report_date {
    type: time
    timeframes: [date, week]
    sql: ${TABLE}.report_date ;;
    convert_tz: yes
  }

  dimension: user_count {
    type: number
    sql: ${TABLE}.user_count ;;
  }

  dimension: platform {
    type: string
    sql: ${TABLE}.platform ;;
  }

  dimension: status {
    type: string
    sql: ${TABLE}.status ;;
  }

  dimension: billing_period {
    type: string
    sql: ${TABLE}.billing_period ;;
  }

  measure: churn_count {
    type: sum
    sql: ${user_count} ;;
    filters: [status: "churn"]
  }

  measure: paused_count {
    type: sum
    sql: ${user_count} ;;
    filters: [status: "paused"]
  }

  measure: dunning_count {
    type: sum
    sql: ${user_count} ;;
    filters: [status: "dunning"]
  }

  measure: converted_count {
    type: sum
    sql: ${user_count} ;;
    filters: [status: "converted"]
  }

  measure: reacquisition_count {
    type: sum
    sql: ${user_count} ;;
    filters: [status: "reacquisition"]
  }

  measure: new_paid_count {
    type: sum
    sql: ${user_count} ;;
    filters: [status: "new_paid"]
  }

  measure: rolling_churn_count {
    type: sum
    sql: ${user_count} ;;
    filters: [status: "rolling_churn"]
  }

  measure: rolling_total_count {
    type: sum
    sql: ${user_count} ;;
    filters: [status: "rolling_total"]
  }
}

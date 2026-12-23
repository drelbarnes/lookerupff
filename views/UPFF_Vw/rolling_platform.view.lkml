view: rolling_platform {
  derived_table: {
    sql:


,sub_count as (
select * from ${sub_count_upff.SQL_TABLE_NAME}
),
cfg AS (
  SELECT report_date
  FROM ${configg.SQL_TABLE_NAME}
),

backfill_cfg as (
  SELECT report_date from ${config_backfill.SQL_TABLE_NAME}
),

churn_ AS (
 SELECT
        user_count,
        billing_period,
       report_date,
        DATE_TRUNC('month', report_date) AS month_start,

        platform
        FROM ${churn.SQL_TABLE_NAME}
        WHERE report_date >= (select * from backfill_cfg)-40
      ),
/*

      -- 2) Chargebee cancellations -> treat as 'web' platform (adjust if you prefer a different label)
      user_cancelled_counts2 AS (
 SELECT
        subscription_id AS user_id,
        billing_period,
        event_date_utc AS report_date,
        DATE_TRUNC('month', report_date) AS month_start,

        'web'::VARCHAR AS platform
        FROM {chargebee_cancellations.SQL_TABLE_NAME}
        WHERE
        secs_since_activation > 10000
        -- The dunning exclusion is still switched off, as before. The old
        -- commented-out version, if restored, would replace the line above with:
        --   ((NOT is_dunning AND secs_since_activation > 10000) OR cancel_reason_code IS NULL)
        AND is_up
        AND event_date_utc >= (select * from backfill_cfg)
      ),


      -- 3) Vimeo OTT webhook expirations (source of cancellations)
      vm AS (
      SELECT
      DATE(timestamp)                    AS report_date,
      CAST(user_id AS VARCHAR)           AS user_id,
      DATE_TRUNC('month', timestamp)     AS month_start,
      subscription_frequency             AS billing_period,
      platform
      FROM vimeo_ott_webhook.customer_product_expired
      WHERE date(timestamp) >= (SELECT max(report_date) - 31 FROM cfg)

      UNION ALL

      SELECT
      DATE(timestamp)                    AS report_date,
      CAST(user_id AS VARCHAR)           AS user_id,
      DATE_TRUNC('month', timestamp)     AS month_start,
      subscription_frequency             AS billing_period,
      platform
      FROM vimeo_ott_webhook.customer_product_disabled
      WHERE date(timestamp) >= (SELECT max(report_date) - 31 FROM cfg)
      ),



      -- 4) Union all cancellations across sources (now with platform)
      user_cancelled_counts AS (
      SELECT report_date, user_id, billing_period, month_start, platform
      FROM user_cancelled_counts2
      UNION ALL
      SELECT report_date, user_id, billing_period, month_start, platform
      FROM vm
      ),
      */

      -- 5) 30-day rolling unique cancellations by platform
      report_dates AS (
    SELECT DISTINCT report_date, platform
    FROM churn_
    WHERE report_date >= (SELECT * FROM backfill_cfg)-40
),

rolling_churn AS (
    SELECT
        d.report_date,
        d.platform,
        SUM(CASE WHEN c.billing_period = 'monthly'
                 THEN COALESCE(c.user_count, 0) ELSE 0 END)
            AS rolling_30_day_unique_user_count_monthly,
        SUM(CASE WHEN c.billing_period = 'yearly'
                 THEN COALESCE(c.user_count, 0) ELSE 0 END)
            AS rolling_30_day_unique_user_count_yearly
    FROM report_dates d
    JOIN churn_ c
        ON c.platform = d.platform
        AND c.report_date BETWEEN d.report_date - INTERVAL '29 days'
                              AND d.report_date
    GROUP BY d.report_date, d.platform
),


      total_paid_subs AS (
      SELECT
      report_date,
      platform,
      SUM(CASE WHEN billing_period = 'monthly' THEN user_count ELSE 0 END) AS total_paid_subs_monthly,
      SUM(CASE WHEN billing_period = 'yearly' THEN user_count ELSE 0 END)  AS total_paid_subs_yearly
      FROM sub_count
      GROUP BY report_date, platform
      ),

      total_paid_subs1 AS (
      SELECT
      t.report_date::date  AS report_date,
      t.platform::varchar  AS platform,
      t.total_paid_subs_monthly::bigint AS total_paid_subs_monthly,
      t.total_paid_subs_yearly::bigint  AS total_paid_subs_yearly
      FROM total_paid_subs t

      ),

      -- 11) Collapse to one row per date × platform (if duplicates exist)
      total_paid_subs2 AS (
      SELECT
      report_date,
      platform,
      SUM(total_paid_subs_monthly) AS total_paid_subs_monthly,
      SUM(total_paid_subs_yearly)  AS total_paid_subs_yearly
      FROM total_paid_subs1
      GROUP BY report_date, platform
      ),

      -- 12) Final join + platform-partitioned LAGs
      result AS (
      SELECT
      rc.report_date,
      rc.platform,
      rc.rolling_30_day_unique_user_count_yearly,
      rc.rolling_30_day_unique_user_count_monthly,
      tps.total_paid_subs_yearly,
      tps.total_paid_subs_monthly,
      LAG(tps.total_paid_subs_monthly, 30) OVER (
      PARTITION BY tps.platform ORDER BY tps.report_date
      ) AS total_rolling_monthly,
      LAG(tps.total_paid_subs_yearly, 30) OVER (
      PARTITION BY tps.platform ORDER BY tps.report_date
      ) AS total_rolling_yearly
      FROM rolling_churn rc
      LEFT JOIN total_paid_subs2 tps
      ON rc.report_date = tps.report_date
      AND rc.platform    = tps.platform
      )

      SELECT *
      FROM result
      ORDER BY report_date, platform;;

    sql_trigger_value: SELECT TO_CHAR(DATEADD(minute, -615, GETDATE()), 'YYYY-MM-DD');;
    #sql_trigger_value:  SELECT TO_CHAR(DATE_TRUNC('day', CURRENT_TIMESTAMP) + INTERVAL '9 hours 45 minutes', 'YYYY-MM-DD');;
    distribution: "report_date"
    sortkeys: ["report_date"]
  }

  dimension: date {
    type: date
    sql:  ${TABLE}.report_date ;;
    primary_key: yes
  }
  dimension_group: report_date {
    type: time
    timeframes: [date, week]
    sql: ${TABLE}.report_date ;;

  }

  dimension: platform {
    type: string
    sql: ${TABLE}.platform ;;
  }


  dimension: total_paid_subs_yearly {
    type: number
    sql: ${TABLE}.total_paid_subs_yearly ;;
  }

  dimension: total_paid_subs_monthly {
    type: number
    sql: ${TABLE}.total_paid_subs_monthly ;;
  }


  dimension: yearly_rolling_subs {
    type: number
    sql: ${TABLE}.total_rolling_yearly ;;
    hidden: no
  }
  dimension: monthly_rolling_subs{
    type: number
    sql: ${TABLE}.total_rolling_monthly ;;
    hidden: no
  }

  dimension: 30_day_rolling_churn_monthly {
    type: number
    sql: ${TABLE}.rolling_30_day_unique_user_count_monthly ;;
    hidden: no
  }

  dimension: 30_day_rolling_churn_yearly {
    type: number
    sql: ${TABLE}.rolling_30_day_unique_user_count_yearly ;;
    hidden: no
  }
}

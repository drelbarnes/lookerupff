
view: day_of_web_order_completed_events {
  derived_table: {
    sql: {% raw %} SELECT
          CASE LOWER(TRIM(brand))
               WHEN 'upfaithandfamily' THEN 'UP Faith & Family'
               WHEN 'gaithertv'        THEN 'GaitherTV+'
               WHEN 'minno'            THEN 'Minno'
               ELSE COALESCE(brand, 'Unknown')
          END                                            AS streaming_service
        , CASE WHEN NULLIF(TRIM(value), '') IS NULL     THEN 'Unknown'
               WHEN NULLIF(TRIM(value), '')::FLOAT < 30 THEN 'Monthly'
               ELSE 'Yearly' END                         AS plan_frequency
        , TRIM(value)                                    AS price
        , COUNT(*)                                       AS orders
        , MAX(CONVERT_TIMEZONE('UTC', 'America/New_York', received_at)) AS latest_order_et
      FROM javascript_upentertainment_checkout.order_completed
      WHERE DATE(CONVERT_TIMEZONE('UTC', 'America/New_York', received_at))
            = DATE(CONVERT_TIMEZONE('UTC', 'America/New_York', GETDATE()))
        AND brand = 'upfaithandfamily'
      GROUP BY 1, 2, 3
      ORDER BY 1, 2, 3 {% endraw %} ;;
  }

  measure: count {
    type: count
    drill_fields: [detail*]
  }

  dimension: streaming_service {
    type: string
    sql: ${TABLE}.streaming_service ;;
  }

  dimension: plan_frequency {
    type: string
    sql: ${TABLE}.plan_frequency ;;
  }

  dimension: price {
    type: string
    sql: ${TABLE}.price ;;
  }

  dimension: orders {
    type: number
    sql: ${TABLE}.orders ;;
  }

  dimension_group: latest_order_et {
    type: time
    sql: ${TABLE}.latest_order_et ;;
  }

  set: detail {
    fields: [
        streaming_service,
	plan_frequency,
	price,
	orders,
	latest_order_et_time
    ]
  }
}

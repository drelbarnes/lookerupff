connection: "upff"
include: "/views/UPFF_Vw/paid_sub_count.view.lkml"
include: "/views/UPFF_Vw/UPFF_analytics_Vw.view.lkml"
include: "/views/UPFF_Vw/UPFF_analytics_Vw_v2.view.lkml"
include: "/views/UPFF_Vw/rolling.view.lkml"
include: "/views/UPFF_Vw/configg.view.lkml"
include: "/views/UPFF_Vw/config_backfill.view.lkml"
include: "/views/UPFF_Vw/rolling_platform.view.lkml"
include: "/views/UPFF_Vw/ios.view.lkml"
include: "/views/UPFF_Vw/running.view.lkml"
include: "/views/UPFF_Vw/trials_by_platform.view.lkml"
include: "/views/UPFF_Vw/subscriber_data.view.lkml"
include: "/views/UPFF_Vw/vimeo.view.lkml"
include: "/views/UPFF_Vw/free_trials.view.lkml"
include: "/views/UPFF_Vw/free_trials_historical.view.lkml"
include: "/views/UPFF_Vw/converted.view.lkml"
include: "/views/UPFF_Vw/sub_count_upff.view.lkml"
include: "/views/UPFF_Vw/sub_count_v2.view.lkml"
include: "/views/UPFF_Vw/churn_gain_upff.view.lkml"
include: "/views/UPFF_Vw/vimeo_webhook.view.lkml"
include: "/views/UPFF_Vw/chargebee_webhook.view.lkml"
include: "/views/UPFF_Vw/post_trial_refund.view.lkml"
include: "/views/UPFF_Vw/roku.view.lkml"
include: "/views/UPFF_Vw/paused.view.lkml"
include: "/views/UPFF_Vw/churn.view.lkml"
include: "/views/UPFF_Vw/ltv_cpa_upff.view.lkml"
include: "/views/UPFF_Vw/watch_time.view.lkml"
include: "/views/UPFF_Vw/monthly_report.view.lkml"
include: "/views/UPFF_Vw/daily_spend.view.lkml"
include: "/views/UPFF_Vw/trial_converted.view.lkml"
include: "/views/UPFF_Vw/watch_time_average.view.lkml"
include: "/views/UPFF_Vw/paused_dates.view.lkml"
include: "/views/UPFF_Vw/churn_gateway.view.lkml"
include: "/views/UPFF_Vw/dunning.view.lkml"
include: "/views/UPFF_Vw/watch_rate.view.lkml"
include: "/views/UPFF_Vw/bundle.view.lkml"
include: "/views/UPFF_Vw/bundle_conversion.view.lkml"
include: "/views/UPFF_Vw/churn_gain_historical.view.lkml"
include: "/views/UPFF_Vw/churn_web.view.lkml"
include: "/views/UPFF_Vw/chargebee_cancellations.view.lkml"
include: "/views/UPFF_Vw/test1.view.lkml"

explore: UPFF_analytics_Vw {
  label: "UPFF_analytics_Vw"
  join: rolling {
    type: left_outer
    sql_on:  ${rolling.date}=${UPFF_analytics_Vw.date}  ;;
    relationship: many_to_many
  }

  join: ios {
    type: left_outer
    sql_on:  ${ios.report_date_date}=${UPFF_analytics_Vw.date} and ${ios.billing_period}=${UPFF_analytics_Vw.billing_period} ;;
    relationship: many_to_many
  }

  join: running {
    type: left_outer
    sql_on:  ${running.report_date_date}=${UPFF_analytics_Vw.date}  ;;
    relationship: many_to_many
  }

  join: free_trials {
    type: left_outer
    sql_on: ${free_trials.date}=${UPFF_analytics_Vw.date}  ;;
    relationship: many_to_many
  }

}

explore: converted {
  label: "UPFF Conversion V2"

  join: free_trials_historical {
    type: left_outer
    sql_on: ${free_trials_historical.date}=${converted.date}  ;;
    relationship: many_to_many
  }
}

explore: free_trials {
  label: "UPFF Free Trials VW"
}

explore: subscriber_data {
  label: "UPFF Subscriber Data"
}

explore: vimeo {
  label: "UPFF Resubscribers"
}

explore: sub_count {
  from: sub_count_upff
  label: "UPFF V2 sub count"
}

explore: sub_count_v2 {
  label: "UPFF V2 sub count V2"
}

explore: churn_gain {
  from: churn_gain_upff
  label: "UPFF V2 New Paid Sub | Churn"
}

explore: post_trial_refund {
  label: "UPFF Post Trial Refund"
}

explore: paused {
  label: "UPFF Subscription Paused Data"
}

explore: paused_dates {
  label: "UPFF Subscription Paused Data2"
}

explore: ltv_cpa {
  from: ltv_cpa_upff
  label: "UPFF V2 LTV CPA"
}

explore: watch_time {
  label: "UPFF watch_duration"
}

explore: watch_time_average {
  label: "UPFF average watch duration"
}

explore: churn {
  label: "UPFF churn test"
}

explore: monthly_report {
  label: "UPFF monthly report"
}

explore: daily_spend {
  label: "UPFF daily spend v2"
}

datagroup: upff_acquisition_v2 {
  description: "Datagroup for UPFF Acquisition PDTs. "
  sql_trigger: SELECT FLOOR((EXTRACT(epoch from CONVERT_TIMEZONE('UTC','America/New_York', GETDATE())) - 60*60*12) / (60*60*24));;
  max_cache_age: "5 minutes"
}

explore: churn_gateway {
  label: "UPFF churn gateway"
}

explore: dunning {
  label: "UPFF Dunning count"
}

explore: watch_rate {
  label: "UPFF paid users watching content"
}

explore: bundle {
  label: "UPFF Bundles"
}

explore: bundle_conversion {
  label: "UPFF Bundle Conversion"
}

explore: rolling_platform {
  label: "UPFF rolling platform"
}

explore: churn_web {
  label: "UPFF Churn Web only"
}

explore: test1 {
  label: "test1"
}

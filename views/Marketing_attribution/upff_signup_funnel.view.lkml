# =============================================================================
# UP Faith & Family Sign-Up Funnel (iOS + Android + Connected TV + Web): Current vs Prior
# Optimized for Looker Conversational Analytics:
#   - Every visible field has a plain-language label and a description that
#     defines it, says when to use it, and lists common synonyms.
#   - Technical helper fields are hidden so the agent only sees business fields.
#   - Filterable dimensions list their valid values (suggestions).
#   - Rates are stored as ratios and formatted as percentages; changes are in
#     percentage points and say so in the label.
#   - Web entries carry the UTM campaign fields (source, name, medium, content,
#     term) and a Marketing Platform bucket from the user's FIRST page view in
#     each period. The "Web Campaign Filters" apply to Web users only: mobile
#     (iOS, Android) and Connected TV (Roku, Amazon Fire TV, Vizio TV) users
#     always pass through, so app data stays in every result.
#     The filters run inside the derived table, so every metric (including the
#     average daily rates) reflects them. App rows show "Mobile App (no UTM)" or
#     "Connected TV (no UTM)".
#
#   Apps use 3 steps (1, 3, 4) for all dates: the iOS app update on 2026-11-13 removed
#   Sign Up Viewed, and the other apps are normalized to match. Web keeps 4 steps.
#   Step | iOS / Android / CTV      | Web
#   -----+--------------------------+-------------------------------------------
#   CTV  = Roku (roku), Amazon Fire TV (amazon_fire_tv), Vizio TV (vizio_tv);
#          same Segment app tables as ios and android.
#   1    | App Installed            | Landing Page Visit (/stream/, /subscribe/)
#   2    | Sign Up Viewed           | Product Viewed
#   3    | Subscription Plan Chosen | Signed Up
#   4    | Order Completed          | Order Completed
#
# Trial to paid. WEB: user-level, email -> Chargebee payment_succeeded.
# MOBILE + CTV: aggregate. Vimeo OTT trial conversions are counted by the day
# they were received and aligned to the period and platform (ios+tvos -> iOS,
# android+android_tv -> Android, amazon_fire_tv+amazon_fire_tablet -> Amazon
# Fire TV), because app orders lack an identifier to match them user by user.
# Each order also carries user_email and user_id (Customer Email / User ID).
# Customer Type: Net New vs Rejoin (iOS/Android/Fire TV: context_transaction_purchase_context;
# Roku/Vizio TV: "view";
# web: order_completed vs order_resubscribed). Rejoins are paid at the order.
# Bundles (Web only): Bundle Type from Chargebee subscription_created items for the
# order's email; Bundle Upsell Rate = bundle orders / web orders.
# Landing Page: first page of the web visitor's first site visit; Landing Page Filter +
# Landing Page Share = share of web traffic on chosen pages. Traffic Type groups UTMs.
# Device Name: parsed from the web visitor's context_user_agent (apps show their app).
# Plan Frequency: Monthly / Yearly (apps: context_transaction_product_sku;
# web: value 5.99 / 59.99). Plan Frequency Filter narrows orders only.
# Offer by order date:
#   - Before 2026-09-09: 7-day FREE TRIAL. Web trials convert if a matching
#     Chargebee payment lands within 10 days of the order (7-day trial + 3-day
#     grace); app trials are counted in aggregate (see above).
#   - On/after 2026-09-09: PAID ONLY test (no free trial). The order itself
#     is the payment, so every order counts as a paying customer.
#
# Marketing spend: daily paid media spend (Google Ads, Facebook, and channels
# entered in looker.get_channel_spend) is appended as separate spend rows with
# no user, assigned to the Current/Prior Period by spend date. Spend is not
# split by platform; CPA = spend / Order Completed or / Paying Customers.
#
# User key: Segment anonymous_id; when it is empty or NULL, a fallback is
# used on every funnel step: context_ip (prefixed 'ip:') for iOS, Android,
# Amazon Fire TV and Web; device_id (prefixed 'device:') for Roku and Vizio TV,
# whose tables have no context_ip. The Vimeo trial-converted match is
# unchanged (user_id).
#
# Grain: one row per user per funnel step. A "user" is an anonymous_id per
# platform per period (first entry on that platform in the period's date range);
# steps are 1-4 plus an OVERALL row. User counts are distinct, so step rows
# never inflate totals. Dialect: Redshift.
# =============================================================================

view: upff_signup_funnel {
  label: "UPFF Sign-Up Funnel"

  # ---------------------------------------------------------------------------
  # Inputs: comparison periods and attribution window
  # ---------------------------------------------------------------------------

  filter: current_period {
    type: date
    label: "Current Period"
    description: "Date range of entries (app installs or landing page visits) for the current period being analyzed. Defaults to the last 7 full days. Examples: 'this week', 'this month', 'last 30 days', '2026/09/20 to 2026/09/27'. Also called: this period, current week, current month, selected period."
  }

  filter: prior_period {
    type: date
    label: "Prior Period"
    description: "Date range of entries for the comparison period. Defaults to the 7 days before the current period. Examples: 'last week', 'last month', or the same dates last year for a year-over-year comparison. Also called: previous period, comparison period, last week, baseline."
  }

  parameter: attribution_days {
    type: unquoted
    label: "Attribution Window (Days)"
    description: "Number of days after entry that a user has to complete each funnel step and still count as converted. Default is 3 days. Also called: conversion window, lookback window."
    allowed_value: { label: "1 day"   value: "1" }
    allowed_value: { label: "3 days"  value: "3" }
    allowed_value: { label: "7 days"  value: "7" }
    allowed_value: { label: "14 days" value: "14" }
    allowed_value: { label: "30 days" value: "30" }
    default_value: "3"
  }

  # ---------------------------------------------------------------------------
  # Web campaign filters (apply to Web users only; app users always included)
  # ---------------------------------------------------------------------------

  filter: landing_page_filter {
    type: string
    label: "Landing Page Filter"
    description: "Pick one or more website landing pages (e.g. /stream/, /plans/). Landing Page Share then shows the percent of web visitors whose first page was one of them, versus the rest of the website. Web visitors as a whole stay complete, so the share reads correctly. Leave empty and the share is 100%."
    suggest_dimension: landing_page
  }

  filter: bundle_type_filter {
    type: string
    label: "Bundle Type Filter"
    description: "Limits the bundle counts (Bundle Orders and the per-bundle measures) to the selected bundle type(s), while web visitors and web orders stay complete, so Bundle Upsell Rate and Bundle Conversion Rate read correctly for that bundle. Use this, not the Bundle Type field, to focus on one bundle."
    suggestions: ["UP Entertainment Bundle", "GaitherTV+ Bundle", "Minno Bundle", "GaitherTV+ Minno Bundle"]
  }

  filter: plan_frequency_filter {
    type: string
    label: "Plan Frequency Filter"
    description: "Limits conversions and paying customers to orders on the selected plan (Monthly or Yearly). Entries and earlier funnel steps are not affected, so conversion rates stay correct (e.g. monthly conversion rate = monthly orders / all entries). Vizio TV records no plan, so its orders are estimated: each Vizio order counts toward Monthly and Yearly in the same proportion as all other platforms' orders in that period (counts may show as estimates). Use this, not the Plan Frequency dimension, to filter. App free-trial conversions (counted in aggregate from Vimeo) are filtered by their subscription_frequency."
    suggestions: ["Monthly", "Yearly", "Unknown"]
  }

  filter: marketing_platform_filter {
    type: string
    group_label: "Web Campaign Filters (Web only)"
    label: "Marketing Platform Filter"
    description: "Limits WEB users to those who arrived from the selected marketing platform(s), e.g. Meta Ads or Google Search. iOS, Android and Connected TV users are not affected and stay in every result. Use this (not the Marketing Platform dimension) to filter by channel."
    suggestions: ["Google Search", "Google PMax", "Google Display", "YouTube", "Meta Ads", "Bing Ads", "HubSpot", "UPtv Digital", "ChatGPT", "Organic Search", "Organic Social", "Others", "Unknown"]
  }

  filter: campaign_source_filter {
    type: string
    group_label: "Web Campaign Filters (Web only)"
    label: "Campaign Source Filter"
    description: "Limits WEB users to those whose arriving visit had the selected utm_source(s). iOS, Android and Connected TV users are not affected. Use this (not the Campaign Source dimension) to filter by source."
    suggest_dimension: campaign_source
  }

  filter: campaign_name_filter {
    type: string
    group_label: "Web Campaign Filters (Web only)"
    label: "Campaign Name Filter"
    description: "Limits WEB users to those whose arriving visit had the selected utm_campaign(s). iOS, Android and Connected TV users are not affected. Use this (not the Campaign Name dimension) to filter by campaign."
    suggest_dimension: campaign_name
  }

  filter: campaign_medium_filter {
    type: string
    group_label: "Web Campaign Filters (Web only)"
    label: "Campaign Medium Filter"
    description: "Limits WEB users to those whose arriving visit had the selected utm_medium(s), e.g. cpc or email. iOS, Android and Connected TV users are not affected."
    suggest_dimension: campaign_medium
  }

  derived_table: {
    sql:
      WITH

                  -- ---------- Unioned event sources ----------
                  -- Web carries Segment UTM fields (context_campaign_*) and the browser user agent; mobile and CTV apps have neither.
                  entry_events AS (
                      SELECT 'iOS'::VARCHAR(32) AS platform, COALESCE(NULLIF(TRIM(anonymous_id), ''), 'ip:' || NULLIF(TRIM(context_ip), '')) AS anonymous_id, received_at,
                             CAST(NULL AS VARCHAR(512)) AS campaign_source,
                             CAST(NULL AS VARCHAR(512)) AS campaign_name,
                             CAST(NULL AS VARCHAR(512)) AS campaign_medium,
                             CAST(NULL AS VARCHAR(512)) AS campaign_content,
                             CAST(NULL AS VARCHAR(512)) AS campaign_term,
                             'Mobile App (no UTM)'::VARCHAR(64) AS marketing_platform,
                             CAST(NULL AS VARCHAR(2048)) AS user_agent,
                             CAST(NULL AS VARCHAR(1024)) AS landing_path
                      FROM ios.app_installed
                      UNION ALL
                      SELECT 'Android', COALESCE(NULLIF(TRIM(anonymous_id), ''), 'ip:' || NULLIF(TRIM(context_ip), '')) AS anonymous_id, received_at,
                             CAST(NULL AS VARCHAR(512)), CAST(NULL AS VARCHAR(512)), CAST(NULL AS VARCHAR(512)),
                             CAST(NULL AS VARCHAR(512)), CAST(NULL AS VARCHAR(512)),
                             'Mobile App (no UTM)'::VARCHAR(64),
                             CAST(NULL AS VARCHAR(2048)),
                             CAST(NULL AS VARCHAR(1024))
                      FROM android.app_installed
                      UNION ALL
                      SELECT 'Roku', COALESCE(NULLIF(TRIM(anonymous_id), ''), 'device:' || NULLIF(TRIM(device_id::VARCHAR(256)), '')) AS anonymous_id, received_at,
                             CAST(NULL AS VARCHAR(512)), CAST(NULL AS VARCHAR(512)), CAST(NULL AS VARCHAR(512)),
                             CAST(NULL AS VARCHAR(512)), CAST(NULL AS VARCHAR(512)),
                             'Connected TV (no UTM)'::VARCHAR(64),
                             CAST(NULL AS VARCHAR(2048)),
                             CAST(NULL AS VARCHAR(1024))
                      FROM roku.app_installed
                      UNION ALL
                      SELECT 'Amazon Fire TV', COALESCE(NULLIF(TRIM(anonymous_id), ''), 'ip:' || NULLIF(TRIM(context_ip), '')) AS anonymous_id, received_at,
                             CAST(NULL AS VARCHAR(512)), CAST(NULL AS VARCHAR(512)), CAST(NULL AS VARCHAR(512)),
                             CAST(NULL AS VARCHAR(512)), CAST(NULL AS VARCHAR(512)),
                             'Connected TV (no UTM)'::VARCHAR(64),
                             CAST(NULL AS VARCHAR(2048)),
                             CAST(NULL AS VARCHAR(1024))
                      FROM amazon_fire_tv.app_installed
                      UNION ALL
                      SELECT 'Vizio TV', COALESCE(NULLIF(TRIM(anonymous_id), ''), 'device:' || NULLIF(TRIM(device_id::VARCHAR(256)), '')) AS anonymous_id, received_at,
                             CAST(NULL AS VARCHAR(512)), CAST(NULL AS VARCHAR(512)), CAST(NULL AS VARCHAR(512)),
                             CAST(NULL AS VARCHAR(512)), CAST(NULL AS VARCHAR(512)),
                             'Connected TV (no UTM)'::VARCHAR(64),
                             CAST(NULL AS VARCHAR(2048)),
                             CAST(NULL AS VARCHAR(1024))
                      FROM vizio_tv.app_installed
                      UNION ALL
                      SELECT 'Web', COALESCE(NULLIF(TRIM(anonymous_id), ''), 'ip:' || NULLIF(TRIM(context_ip), '')) AS anonymous_id, received_at,
                             context_campaign_source::VARCHAR(512),
                             context_campaign_name::VARCHAR(512),
                             context_campaign_medium::VARCHAR(512),
                             context_campaign_content::VARCHAR(512),
                             context_campaign_term::VARCHAR(512),
                             CASE
                               WHEN LOWER(context_campaign_source) IN ('google','google_ads','adwords')
                                    AND LOWER(context_campaign_medium) IN ('cpc','ppc','paid','g')
                                    AND LOWER(context_campaign_name) LIKE '%display%'                       THEN 'Google Display'
                               WHEN LOWER(context_campaign_source) = 'youtube'                              THEN 'YouTube'
                               WHEN LOWER(context_campaign_source) = 'chatgpt.com'                          THEN 'ChatGPT'
                               WHEN LOWER(context_campaign_source) IN ('google','google_ads','adwords')
                                    AND LOWER(context_campaign_medium) IN ('cpc','ppc','paid','g')
                                    AND (LOWER(context_campaign_name) LIKE '%pmax%'
                                         OR LOWER(context_campaign_name) LIKE '%performance max%')          THEN 'Google PMax'
                               WHEN LOWER(context_campaign_source) IN ('google','google_ads','adwords')
                                    AND LOWER(context_campaign_medium) IN ('cpc','ppc','paid','g')          THEN 'Google Search'
                               WHEN LOWER(context_campaign_source) IN ('facebook','meta','ig','fb','an','fb-sitelink','th','msg',
                                                                       'site_source_name','site.source.name','campaign.name')
                                    OR LOWER(context_campaign_source) LIKE 'meta%'                          THEN 'Meta Ads'
                               WHEN LOWER(context_campaign_source) IN ('bing','bing_ads','microsoft','msn') THEN 'Bing Ads'
                               WHEN LOWER(context_campaign_source) IN ('hubspot','hubspot_upff','hubspot_uptv')
                                    OR LOWER(context_campaign_medium) LIKE 'email%'                         THEN 'HubSpot'
                               WHEN LOWER(context_campaign_source) IN ('uptv','uptv_movies_app')            THEN 'UPtv Digital'
                               WHEN LOWER(context_campaign_medium) = 'organic'
                                    AND LOWER(context_campaign_source) IN ('google','bing','duckduckgo','yahoo') THEN 'Organic Search'
                               WHEN LOWER(context_campaign_medium) IN ('social','organic_social')
                                    OR (LOWER(context_campaign_medium) = 'organic'
                                        AND LOWER(context_campaign_source) IN ('facebook','instagram','tiktok','x','twitter','linkedin'))
                                                                                                            THEN 'Organic Social'
                               WHEN LOWER(context_campaign_source) IN ('organic','direct')                  THEN 'Others'
                               WHEN context_campaign_source IS NULL                                         THEN 'Unknown'
                               ELSE 'Others'
                             END::VARCHAR(64),
                             context_user_agent::VARCHAR(2048),
                             LOWER(TRIM(path))::VARCHAR(1024)
                      FROM javascript_upff_home.pages
                      --WHERE path IN ('/stream/', '/subscribe/')
                  ),

      sign_up_viewed_events AS (
      SELECT 'iOS'::VARCHAR(32) AS platform, COALESCE(NULLIF(TRIM(anonymous_id), ''), 'ip:' || NULLIF(TRIM(context_ip), '')) AS anonymous_id, received_at FROM ios.sign_up_viewed
      UNION ALL
      SELECT 'Android' AS platform, COALESCE(NULLIF(TRIM(anonymous_id), ''), 'ip:' || NULLIF(TRIM(context_ip), '')) AS anonymous_id, received_at FROM android.sign_up_viewed
      UNION ALL
      SELECT 'Roku'    AS platform, COALESCE(NULLIF(TRIM(anonymous_id), ''), 'device:' || NULLIF(TRIM(device_id::VARCHAR(256)), '')) AS anonymous_id, received_at FROM roku.sign_up_viewed
      UNION ALL
      SELECT 'Amazon Fire TV' AS platform, COALESCE(NULLIF(TRIM(anonymous_id), ''), 'ip:' || NULLIF(TRIM(context_ip), '')) AS anonymous_id, received_at FROM amazon_fire_tv.sign_up_viewed
      UNION ALL
      SELECT 'Vizio TV' AS platform, COALESCE(NULLIF(TRIM(anonymous_id), ''), 'device:' || NULLIF(TRIM(device_id::VARCHAR(256)), '')) AS anonymous_id, received_at FROM vizio_tv.sign_up_viewed
      UNION ALL
      SELECT 'Web'     AS platform, COALESCE(NULLIF(TRIM(anonymous_id), ''), 'ip:' || NULLIF(TRIM(context_ip), '')) AS anonymous_id, received_at
      FROM javascript_upentertainment_checkout.product_viewed
      WHERE brand = 'upfaithandfamily'
      ),

      plan_chosen_events AS (
      SELECT 'iOS'::VARCHAR(32) AS platform, COALESCE(NULLIF(TRIM(anonymous_id), ''), 'ip:' || NULLIF(TRIM(context_ip), '')) AS anonymous_id, received_at FROM ios.subscription_plan_chosen
      UNION ALL
      SELECT 'Android' AS platform, COALESCE(NULLIF(TRIM(anonymous_id), ''), 'ip:' || NULLIF(TRIM(context_ip), '')) AS anonymous_id, received_at FROM android.subscription_plan_chosen
      UNION ALL
      SELECT 'Roku'    AS platform, COALESCE(NULLIF(TRIM(anonymous_id), ''), 'device:' || NULLIF(TRIM(device_id::VARCHAR(256)), '')) AS anonymous_id, received_at FROM roku.subscription_plan_chosen
      UNION ALL
      SELECT 'Amazon Fire TV' AS platform, COALESCE(NULLIF(TRIM(anonymous_id), ''), 'ip:' || NULLIF(TRIM(context_ip), '')) AS anonymous_id, received_at FROM amazon_fire_tv.subscription_plan_chosen
      UNION ALL
      SELECT 'Vizio TV' AS platform, COALESCE(NULLIF(TRIM(anonymous_id), ''), 'device:' || NULLIF(TRIM(device_id::VARCHAR(256)), '')) AS anonymous_id, received_at FROM vizio_tv.subscription_plan_chosen
      UNION ALL
      SELECT 'Web'     AS platform, COALESCE(NULLIF(TRIM(anonymous_id), ''), 'ip:' || NULLIF(TRIM(context_ip), '')) AS anonymous_id, received_at
      FROM javascript_upentertainment_checkout.signed_up
      WHERE brand = 'upfaithandfamily'
      ),

      -- Each order carries email (Web match), user_id, customer type and plan frequency.
      --   Customer type: iOS, Android, Fire TV use context_transaction_purchase_context
      --     ('subscription' = Net New, 'reactivation' = Rejoin). Roku and Vizio TV use "view"
      --     (Roku: account_creation = Net New; Vizio: plan_selection = Net New; both:
      --     renewal_gate = Rejoin). Web: order_completed = Net New, order_resubscribed = Rejoin.
      --   Plan frequency, apps: context_transaction_product_sku contains 'monthly' or 'yearly'
      --     (e.g. monthly, upfaithmonthly, com.upfaithandfamily.monthly). Vizio TV has no
      --     product SKU field yet, so its plan frequency is Unknown.
      --     Web: value, cast to a number (5.99/7.99 = Monthly, 59.99/69.99 = Yearly; under $30 = Monthly).
      order_completed_events AS (
      SELECT 'iOS'::VARCHAR(32) AS platform, COALESCE(NULLIF(TRIM(anonymous_id), ''), 'ip:' || NULLIF(TRIM(context_ip), '')) AS anonymous_id, received_at,
      LOWER(TRIM(user_email))::VARCHAR(320) AS customer_email,
      TRIM(user_id::VARCHAR(256))::VARCHAR(256) AS user_id,
      (CASE LOWER(TRIM(context_transaction_purchase_context)) WHEN 'reactivation' THEN 'Rejoin' WHEN 'subscription' THEN 'Net New' ELSE 'Unknown' END)::VARCHAR(16) AS order_type,
      (CASE WHEN LOWER(TRIM(context_transaction_product_sku)) LIKE '%monthly%' THEN 'Monthly' WHEN LOWER(TRIM(context_transaction_product_sku)) LIKE '%yearly%' THEN 'Yearly' ELSE 'Unknown' END)::VARCHAR(16) AS plan_frequency
      FROM ios.order_completed
      UNION ALL
      SELECT 'Android', COALESCE(NULLIF(TRIM(anonymous_id), ''), 'ip:' || NULLIF(TRIM(context_ip), '')) AS anonymous_id, received_at, LOWER(TRIM(user_email)), TRIM(user_id::VARCHAR(256)),
      CASE LOWER(TRIM(context_transaction_purchase_context)) WHEN 'reactivation' THEN 'Rejoin' WHEN 'subscription' THEN 'Net New' ELSE 'Unknown' END,
      CASE WHEN LOWER(TRIM(context_transaction_product_sku)) LIKE '%monthly%' THEN 'Monthly' WHEN LOWER(TRIM(context_transaction_product_sku)) LIKE '%yearly%' THEN 'Yearly' ELSE 'Unknown' END
      FROM android.order_completed
      UNION ALL
      SELECT 'Roku', COALESCE(NULLIF(TRIM(anonymous_id), ''), 'device:' || NULLIF(TRIM(device_id::VARCHAR(256)), '')) AS anonymous_id, received_at, LOWER(TRIM(user_email)), TRIM(user_id::VARCHAR(256)),
      CASE LOWER(TRIM("view")) WHEN 'renewal_gate' THEN 'Rejoin' WHEN 'account_creation' THEN 'Net New' ELSE 'Unknown' END,
      CASE WHEN LOWER(TRIM(context_transaction_product_sku)) LIKE '%monthly%' THEN 'Monthly' WHEN LOWER(TRIM(context_transaction_product_sku)) LIKE '%yearly%' THEN 'Yearly' ELSE 'Unknown' END
      FROM roku.order_completed
      UNION ALL
      SELECT 'Amazon Fire TV', COALESCE(NULLIF(TRIM(anonymous_id), ''), 'ip:' || NULLIF(TRIM(context_ip), '')) AS anonymous_id, received_at, LOWER(TRIM(user_email)), TRIM(user_id::VARCHAR(256)),
      CASE LOWER(TRIM(context_transaction_purchase_context)) WHEN 'reactivation' THEN 'Rejoin' WHEN 'subscription' THEN 'Net New' ELSE 'Unknown' END,
      CASE WHEN LOWER(TRIM(context_transaction_product_sku)) LIKE '%monthly%' THEN 'Monthly' WHEN LOWER(TRIM(context_transaction_product_sku)) LIKE '%yearly%' THEN 'Yearly' ELSE 'Unknown' END
      FROM amazon_fire_tv.order_completed
      UNION ALL
      SELECT 'Vizio TV', COALESCE(NULLIF(TRIM(anonymous_id), ''), 'device:' || NULLIF(TRIM(device_id::VARCHAR(256)), '')) AS anonymous_id, received_at, LOWER(TRIM(user_email)), TRIM(user_id::VARCHAR(256)),
      CASE LOWER(TRIM("view")) WHEN 'renewal_gate' THEN 'Rejoin' WHEN 'plan_selection' THEN 'Net New' ELSE 'Unknown' END,
      'Unknown'  -- Vizio TV has no product SKU field yet
      FROM vizio_tv.order_completed
      UNION ALL
      SELECT 'Web', COALESCE(NULLIF(TRIM(anonymous_id), ''), 'ip:' || NULLIF(TRIM(context_ip), '')) AS anonymous_id, received_at, LOWER(TRIM(user_email)), TRIM(user_id::VARCHAR(256)),
      'Net New',
      -- value is cast to a number first: if it is stored as text, '7.99' < 30 compares as
      -- text ('7' > '3') and every order reads as Yearly. Under $30 = Monthly, $30+ = Yearly.
      CASE WHEN NULLIF(TRIM(value::VARCHAR), '') IS NULL THEN 'Unknown'
      WHEN NULLIF(TRIM(value::VARCHAR), '')::FLOAT < 30 THEN 'Monthly'
      ELSE 'Yearly' END
      FROM javascript_upentertainment_checkout.order_completed
      WHERE brand = 'upfaithandfamily'
      UNION ALL
      -- Web rejoins (re-subscribed customers). customer_id stands in for user_id.
      -- If this table also has a brand column, uncomment the filter so only UPFF rejoins count.
      SELECT 'Web', COALESCE(NULLIF(TRIM(anonymous_id), ''), 'ip:' || NULLIF(TRIM(context_ip), '')) AS anonymous_id, received_at, LOWER(TRIM(user_email)), TRIM(customer_id::VARCHAR(256)),
      'Rejoin',
      'Unknown'
      FROM javascript_upentertainment_checkout.order_resubscribed
      -- WHERE brand = 'upfaithandfamily'
      ),

      -- Match key: email for Web (Chargebee), user_id for mobile and CTV apps (Vimeo OTT).
      -- App email is collected after payment, so it is not on app orders; user_id is.
      paid_events AS (
      SELECT 'Web'::VARCHAR(8) AS paid_source,
      LOWER(TRIM(content_customer_email))::VARCHAR(320) AS match_key,
      received_at AS paid_at
      FROM chargebee_webhook_events.payment_succeeded
      UNION ALL
      SELECT 'App', TRIM(user_id::VARCHAR(256)), received_at
      FROM vimeo_ott_webhook.customer_product_free_trial_converted
      ),

      -- ---------- Step 1: first entry per user per platform in each period ----------
      -- The first entry row is kept whole so its UTM fields describe how the
      -- user arrived (first touch within the period).
      entries AS (
      SELECT platform, anonymous_id, entry_at, period,
      campaign_source, campaign_name, campaign_medium, campaign_content, campaign_term, marketing_platform, user_agent, landing_path
      FROM (
      SELECT platform, anonymous_id, received_at AS entry_at, 'Current' AS period,
      campaign_source, campaign_name, campaign_medium, campaign_content, campaign_term, marketing_platform, user_agent, landing_path,
      ROW_NUMBER() OVER (PARTITION BY platform, anonymous_id ORDER BY received_at) AS rn
      FROM entry_events
      WHERE {% condition current_period %} received_at {% endcondition %}
      AND anonymous_id IS NOT NULL

      UNION ALL

      SELECT platform, anonymous_id, received_at AS entry_at, 'Prior' AS period,
      campaign_source, campaign_name, campaign_medium, campaign_content, campaign_term, marketing_platform, user_agent, landing_path,
      ROW_NUMBER() OVER (PARTITION BY platform, anonymous_id ORDER BY received_at) AS rn
      FROM entry_events
      WHERE {% condition prior_period %} received_at {% endcondition %}
      AND anonymous_id IS NOT NULL
      ) ranked
      WHERE rn = 1
      -- Web Campaign Filters: applied to Web users only; app users always pass
      AND (
      platform <> 'Web'
      OR (    {% condition marketing_platform_filter %} marketing_platform {% endcondition %}
      AND {% condition campaign_source_filter %}    campaign_source    {% endcondition %}
      AND {% condition campaign_name_filter %}      campaign_name      {% endcondition %}
      AND {% condition campaign_medium_filter %}    campaign_medium    {% endcondition %}
      )
      )
      ),

      -- ---------- Step 2 (Web only) ----------
      -- Apps moved to a 3-step sign-up (install -> plan chosen -> order) starting with the
      -- iOS update on 2026-11-13; all apps are normalized to 3 steps for every date so
      -- periods stay comparable. Product Viewed remains step 2 on the website.
      signup_viewed AS (
      SELECT en.platform, en.anonymous_id, en.period, MIN(e.received_at) AS signup_viewed_at
      FROM entries en
      JOIN sign_up_viewed_events e
      ON  e.anonymous_id = en.anonymous_id
      AND e.platform     = en.platform
      AND e.received_at >= en.entry_at
      AND e.received_at <  DATEADD(day, {% parameter attribution_days %}, en.entry_at)
      WHERE en.platform = 'Web'
      GROUP BY en.platform, en.anonymous_id, en.period
      ),

      -- ---------- Step 3 ----------
      -- Web: after Product Viewed. Apps: directly after install (no Sign Up Viewed step).
      plan_chosen AS (
      SELECT sv.platform, sv.anonymous_id, sv.period, MIN(e.received_at) AS plan_chosen_at
      FROM signup_viewed sv
      JOIN entries en
      ON en.anonymous_id = sv.anonymous_id AND en.platform = sv.platform AND en.period = sv.period
      JOIN plan_chosen_events e
      ON  e.anonymous_id = sv.anonymous_id
      AND e.platform     = sv.platform
      AND e.received_at >= sv.signup_viewed_at
      AND e.received_at <  DATEADD(day, {% parameter attribution_days %}, en.entry_at)
      GROUP BY sv.platform, sv.anonymous_id, sv.period

      UNION ALL

      SELECT en.platform, en.anonymous_id, en.period, MIN(e.received_at) AS plan_chosen_at
      FROM entries en
      JOIN plan_chosen_events e
      ON  e.anonymous_id = en.anonymous_id
      AND e.platform     = en.platform
      AND e.received_at >= en.entry_at
      AND e.received_at <  DATEADD(day, {% parameter attribution_days %}, en.entry_at)
      WHERE en.platform <> 'Web'
      GROUP BY en.platform, en.anonymous_id, en.period
      ),

      -- ---------- Step 4 ----------
      order_completed AS (
      SELECT platform, anonymous_id, period, order_completed_at, customer_email, user_id, order_type, plan_frequency,
      CASE WHEN platform = 'Web' THEN customer_email ELSE user_id END AS match_key
      FROM (
      SELECT pc.platform, pc.anonymous_id, pc.period,
      e.received_at AS order_completed_at, e.customer_email, e.user_id, e.order_type, e.plan_frequency,
      ROW_NUMBER() OVER (PARTITION BY pc.platform, pc.anonymous_id, pc.period
      ORDER BY e.received_at) AS rn
      FROM plan_chosen pc
      JOIN entries en
      ON en.anonymous_id = pc.anonymous_id AND en.platform = pc.platform AND en.period = pc.period
      JOIN order_completed_events e
      ON  e.anonymous_id = pc.anonymous_id
      AND e.platform     = pc.platform
      AND e.received_at >= pc.plan_chosen_at
      AND e.received_at <  DATEADD(day, {% parameter attribution_days %}, en.entry_at)
      ) first_order
      WHERE rn = 1
      ),

      -- Web bundles: the products on Chargebee subscriptions created for the order's email
      -- from 1 day before to 2 days after the order. Bundles are sold on the web only.
      web_bundle AS (
      SELECT oc.platform, oc.anonymous_id, oc.period
      , MAX(CASE WHEN cb.item ILIKE '%UP%'      THEN 1 ELSE 0 END) AS has_upff
      , MAX(CASE WHEN cb.item ILIKE '%Gaither%' THEN 1 ELSE 0 END) AS has_gaither
      , MAX(CASE WHEN cb.item ILIKE '%Minno%'   THEN 1 ELSE 0 END) AS has_minno
      FROM order_completed oc
      JOIN (
      SELECT LOWER(TRIM(content_customer_email))                      AS email
      , "timestamp"                                              AS created_at
      , content_subscription_subscription_items_0_item_price_id AS item
      FROM chargebee_webhook_events.subscription_created
      ) cb
      ON  cb.email       = oc.customer_email
      AND cb.created_at >= DATEADD(day, -1, oc.order_completed_at)
      AND cb.created_at <  DATEADD(day,  2, oc.order_completed_at)
      WHERE oc.platform = 'Web'
      AND oc.customer_email IS NOT NULL AND oc.customer_email <> ''
      GROUP BY oc.platform, oc.anonymous_id, oc.period
      ),

      -- Plan mix of every platform except Vizio TV (which has no plan field), per period.
      -- Used to estimate Vizio TV's monthly / yearly split when the Plan Frequency Filter is set.
      plan_mix AS (
      SELECT period
      , SUM(CASE WHEN plan_frequency = 'Monthly' THEN 1 ELSE 0 END)::FLOAT
      / NULLIF(SUM(CASE WHEN plan_frequency IN ('Monthly', 'Yearly') THEN 1 ELSE 0 END), 0) AS monthly_share
      FROM order_completed
      WHERE platform <> 'Vizio TV'
      GROUP BY period
      ),

      -- Period start/end from the Current Period and Prior Period filters
      -- (date_end is the exclusive end). Falls back to the first/last entry
      -- when a filter has an open start or end.
      period_bounds AS (
      SELECT
      period
      , COALESCE(CASE WHEN period = 'Current' THEN CAST({% date_start current_period %} AS TIMESTAMP)
      ELSE CAST({% date_start prior_period %} AS TIMESTAMP) END,
      MIN(entry_at)) AS period_start
      , COALESCE(CASE WHEN period = 'Current' THEN CAST({% date_end current_period %} AS TIMESTAMP)
      ELSE CAST({% date_end prior_period %} AS TIMESTAMP) END,
      DATEADD(day, 1, MAX(entry_at))) AS period_end
      FROM entries
      GROUP BY period
      ),

      -- Vimeo OTT trial conversions in aggregate: counted by the day they were
      -- received (received_at), mapped to funnel platforms, and assigned to the
      -- Current or Prior Period whose date range contains that day.
      --   ios + tvos -> iOS | android + android_tv -> Android
      --   amazon_fire_tv + amazon_fire_tablet -> Amazon Fire TV
      --   roku -> Roku | vizio_tv -> Vizio TV | web -> Web
      vimeo_daily AS (
      SELECT pb.period, v.platform, v.conv_day
      , COUNT(DISTINCT v.user_id)                                                AS trial_conversions
      , COUNT(DISTINCT CASE WHEN v.plan_frequency = 'Monthly' THEN v.user_id END) AS trial_conversions_monthly
      , COUNT(DISTINCT CASE WHEN v.plan_frequency = 'Yearly'  THEN v.user_id END) AS trial_conversions_yearly
      , COUNT(DISTINCT CASE WHEN v.plan_frequency = 'Unknown' THEN v.user_id END) AS trial_conversions_unknown
      FROM (
      SELECT CASE LOWER(TRIM(platform))
      WHEN 'ios'                THEN 'iOS'
      WHEN 'tvos'               THEN 'iOS'
      WHEN 'android'            THEN 'Android'
      WHEN 'android_tv'         THEN 'Android'
      WHEN 'amazon_fire_tv'     THEN 'Amazon Fire TV'
      WHEN 'amazon_fire_tablet' THEN 'Amazon Fire TV'
      WHEN 'roku'               THEN 'Roku'
      WHEN 'vizio_tv'           THEN 'Vizio TV'
      WHEN 'web'                THEN 'Web'
      ELSE 'Other'
      END AS platform,
      DATE_TRUNC('day', received_at) AS conv_day,
      TRIM(user_id::VARCHAR(256))    AS user_id,
      CASE LOWER(TRIM(subscription_frequency))
      WHEN 'monthly' THEN 'Monthly'
      WHEN 'yearly'  THEN 'Yearly'
      ELSE 'Unknown'
      END AS plan_frequency
      FROM vimeo_ott_webhook.customer_product_free_trial_converted
      ) v
      JOIN period_bounds pb
      ON  v.conv_day >= DATE_TRUNC('day', pb.period_start)
      AND v.conv_day <  pb.period_end
      GROUP BY pb.period, v.platform, v.conv_day
      ),

      -- ---------- Daily marketing spend (from the daily_spend view logic) ----------
      -- Google Ads: ad-level cost by campaign (channel = campaign name, as in daily_spend)
      spend_google AS (
      SELECT DATE_TRUNC('day', ads.date_start::TIMESTAMP)  AS spend_date
      , 'Google Ads'::VARCHAR(256)                    AS spend_source
      , c.name::VARCHAR(256)                          AS spend_channel
      , c.name::VARCHAR(512)                          AS spend_campaign
      , SUM(COALESCE(ads.cost, 0) / 1000000.0)        AS spend
      FROM adwords.ad_performance_reports ads
      JOIN adwords.ad_groups g ON ads.ad_group_id = g.id
      JOIN adwords.campaigns c ON g.campaign_id  = c.id
      GROUP BY 1, 2, 3, 4
      ),

      -- Facebook / Meta: insights spend by campaign
      spend_facebook AS (
      SELECT DATE_TRUNC('day', i.date_start::TIMESTAMP) AS spend_date
      , 'Meta Ads'::VARCHAR(256)                   AS spend_source
      , 'Facebook'::VARCHAR(256)                   AS spend_channel
      , b.name::VARCHAR(512)                       AS spend_campaign
      , SUM(COALESCE(i.spend, 0))                  AS spend
      FROM facebook_ads.insights i
      LEFT JOIN facebook_ads.ads a       ON i.ad_id      = a.id
      LEFT JOIN facebook_ads.campaigns b ON a.campaign_id = b.id
      GROUP BY 1, 2, 3, 4
      ),

      -- Other channels entered in Looker (latest entry per date and channel)
      spend_other AS (
      SELECT DATE_TRUNC('day', other_marketing_spend_date::TIMESTAMP) AS spend_date
      , other_marketing_spend_channel::VARCHAR(256)              AS spend_source
      , other_marketing_spend_channel::VARCHAR(256)              AS spend_channel
      , CAST(NULL AS VARCHAR(512))                                AS spend_campaign
      , other_marketing_spend_spend                               AS spend
      FROM (
      SELECT other_marketing_spend_date, other_marketing_spend_channel, other_marketing_spend_spend,
      ROW_NUMBER() OVER (PARTITION BY other_marketing_spend_date, other_marketing_spend_channel
      ORDER BY original_timestamp DESC) AS rn
      FROM looker.get_channel_spend
      ) latest
      WHERE rn = 1 AND other_marketing_spend_date IS NOT NULL
      ),

      -- Spend by day, channel and campaign, assigned to the Current or Prior Period
      -- whose dates contain the day
      spend_rows AS (
      SELECT pb.period, pb.period_start, sd.spend_date, sd.spend_source, sd.spend_channel, sd.spend_campaign, SUM(sd.spend) AS spend
      FROM (
      SELECT * FROM spend_google
      UNION ALL SELECT * FROM spend_facebook
      UNION ALL SELECT * FROM spend_other
      ) sd
      JOIN period_bounds pb
      ON  sd.spend_date >= DATE_TRUNC('day', pb.period_start)
      AND sd.spend_date <  pb.period_end
      GROUP BY 1, 2, 3, 4, 5, 6
      ),

      -- App user_id can be missing on the first order row (identify happens around
      -- registration), so resolve it from ANY order event for the same user.
      app_user_ids AS (
      SELECT DISTINCT platform, anonymous_id, user_id
      FROM order_completed_events
      WHERE platform <> 'Web' AND user_id IS NOT NULL AND user_id <> ''
      ),

      -- User-level paid match for WEB free-trial orders: email -> Chargebee,
      -- from 1 day before to 10 days after the order. Mobile and CTV trials are
      -- measured in aggregate instead (see vimeo_daily), because app orders
      -- lack a reliable identifier to tie them to Vimeo trial conversions.
      paid AS (
      SELECT platform, anonymous_id, period, MIN(paid_at) AS paid_at
      FROM (
      SELECT oc.platform, oc.anonymous_id, oc.period, pe.paid_at
      FROM order_completed oc
      JOIN paid_events pe
      ON  pe.paid_source = 'Web'
      AND pe.match_key   = oc.customer_email
      AND pe.paid_at    >= DATEADD(day, -1, oc.order_completed_at)
      AND pe.paid_at    <  DATEADD(day, 10, oc.order_completed_at)
      WHERE oc.platform = 'Web'
      AND oc.order_type <> 'Rejoin'
      AND oc.customer_email IS NOT NULL AND oc.customer_email <> ''
      AND oc.order_completed_at < '2026-09-09'

      ) matched
      GROUP BY platform, anonymous_id, period
      ),

      user_funnel AS (
      SELECT
      en.platform
      , CASE WHEN en.platform = 'Web'                                   THEN 'Web'
      WHEN en.platform IN ('Roku', 'Amazon Fire TV', 'Vizio TV')     THEN 'Connected TV'
      ELSE 'Mobile App' END AS platform_group
      , en.anonymous_id
      , en.period
      , en.entry_at
      , DATE_TRUNC('day', en.entry_at) AS entry_day
      , en.campaign_source
      , en.campaign_name
      , en.campaign_medium
      , en.campaign_content
      , en.campaign_term
      , en.marketing_platform
      , sv.signup_viewed_at
      , pc.plan_chosen_at
      , oc.order_completed_at
      , oc.customer_email
      , COALESCE(oc.user_id, uid.user_id) AS user_id
      -- Paid-only orders (on/after 2026-09-09) and rejoins are paid at the order itself
      , CASE WHEN oc.order_completed_at >= '2026-09-09' OR oc.order_type = 'Rejoin' THEN oc.order_completed_at
      ELSE pd.paid_at END AS paid_at
      , oc.order_type
      , oc.plan_frequency
      -- Vizio TV only: estimated share of its orders that are monthly (all other platforms' mix)
      , CASE WHEN en.platform = 'Vizio TV' THEN pm.monthly_share END AS est_monthly_share
      -- Browser user agent from the first site visit (Web only)
      , en.user_agent
      -- Bundle on the order (Web only; bundles are not sold in the apps)
      , CASE
      WHEN oc.order_completed_at IS NULL THEN NULL
      WHEN en.platform <> 'Web'          THEN 'App (no bundles)'
      WHEN wb.anonymous_id IS NULL       THEN 'Unmatched'
      WHEN wb.has_upff = 1 AND wb.has_gaither = 1 AND wb.has_minno = 1 THEN 'UP Entertainment Bundle'
      WHEN wb.has_upff = 1 AND wb.has_gaither = 1 AND wb.has_minno = 0 THEN 'GaitherTV+ Bundle'
      WHEN wb.has_upff = 1 AND wb.has_gaither = 0 AND wb.has_minno = 1 THEN 'Minno Bundle'
      WHEN wb.has_upff = 0 AND wb.has_gaither = 1 AND wb.has_minno = 1 THEN 'GaitherTV+ Minno Bundle'
      ELSE 'No Bundle'
      END::VARCHAR(32) AS bundle_type
      -- First page of the visitor's first site visit in the period (Web only)
      , en.landing_path
      FROM entries en
      LEFT JOIN signup_viewed sv
      ON sv.anonymous_id = en.anonymous_id AND sv.platform = en.platform AND sv.period = en.period
      LEFT JOIN plan_chosen pc
      ON pc.anonymous_id = en.anonymous_id AND pc.platform = en.platform AND pc.period = en.period
      LEFT JOIN order_completed oc
      ON oc.anonymous_id = en.anonymous_id AND oc.platform = en.platform AND oc.period = en.period
      LEFT JOIN paid pd
      ON pd.anonymous_id = en.anonymous_id AND pd.platform = en.platform AND pd.period = en.period
      LEFT JOIN plan_mix pm
      ON pm.period = en.period
      LEFT JOIN web_bundle wb
      ON wb.anonymous_id = en.anonymous_id AND wb.platform = en.platform AND wb.period = en.period
      LEFT JOIN (SELECT platform, anonymous_id, MAX(user_id) AS user_id FROM app_user_ids GROUP BY platform, anonymous_id) uid
      ON uid.anonymous_id = oc.anonymous_id AND uid.platform = oc.platform
      ),

      user_days AS (
      SELECT
      uf.anonymous_id || '|' || uf.platform || '|' || uf.period AS user_pk
      , uf.*
      -- Day number within the period (1 = first entry day), shared by all platforms
      , DATEDIFF(day, MIN(uf.entry_day) OVER (PARTITION BY uf.period), uf.entry_day) + 1 AS day_of_period

      -- Same-day counts for the average daily rates, at three levels:
      --   _all = all platforms, _group = Mobile App / Connected TV / Web, _platform = each platform
      , COUNT(*)                   OVER (PARTITION BY uf.period, uf.entry_day)                    AS day_entries_all
      , COUNT(*)                   OVER (PARTITION BY uf.period, uf.platform_group, uf.entry_day) AS day_entries_group
      , COUNT(*)                   OVER (PARTITION BY uf.period, uf.platform, uf.entry_day)       AS day_entries_platform
      , COUNT(uf.signup_viewed_at) OVER (PARTITION BY uf.period, uf.entry_day)                    AS day_signup_viewed_all
      , COUNT(uf.signup_viewed_at) OVER (PARTITION BY uf.period, uf.platform_group, uf.entry_day) AS day_signup_viewed_group
      , COUNT(uf.signup_viewed_at) OVER (PARTITION BY uf.period, uf.platform, uf.entry_day)       AS day_signup_viewed_platform
      , COUNT(uf.plan_chosen_at)   OVER (PARTITION BY uf.period, uf.entry_day)                    AS day_plan_chosen_all
      , COUNT(uf.plan_chosen_at)   OVER (PARTITION BY uf.period, uf.platform_group, uf.entry_day) AS day_plan_chosen_group
      , COUNT(uf.plan_chosen_at)   OVER (PARTITION BY uf.period, uf.platform, uf.entry_day)       AS day_plan_chosen_platform
      -- Users eligible for Product Viewed (web entries only)
      , COUNT(CASE WHEN uf.platform = 'Web' THEN 1 END) OVER (PARTITION BY uf.period, uf.entry_day)                    AS day_web_entries_all
      , COUNT(CASE WHEN uf.platform = 'Web' THEN 1 END) OVER (PARTITION BY uf.period, uf.platform_group, uf.entry_day) AS day_web_entries_group
      , COUNT(CASE WHEN uf.platform = 'Web' THEN 1 END) OVER (PARTITION BY uf.period, uf.platform, uf.entry_day)       AS day_web_entries_platform
      -- Users eligible for Plan Chosen: web users who reached Product Viewed, plus every app user
      , COUNT(CASE WHEN uf.platform <> 'Web' OR uf.signup_viewed_at IS NOT NULL THEN 1 END) OVER (PARTITION BY uf.period, uf.entry_day)                    AS day_pre_plan_all
      , COUNT(CASE WHEN uf.platform <> 'Web' OR uf.signup_viewed_at IS NOT NULL THEN 1 END) OVER (PARTITION BY uf.period, uf.platform_group, uf.entry_day) AS day_pre_plan_group
      , COUNT(CASE WHEN uf.platform <> 'Web' OR uf.signup_viewed_at IS NOT NULL THEN 1 END) OVER (PARTITION BY uf.period, uf.platform, uf.entry_day)       AS day_pre_plan_platform
      -- Aggregate Vimeo trial conversions for this period/platform/day, carried on
      -- exactly one user row so SUM() never double counts
      , CASE WHEN uf.platform_day_rn = 1 THEN COALESCE(vd.trial_conversions, 0) ELSE 0 END         AS vimeo_trial_conversions
      , CASE WHEN uf.platform_day_rn = 1 THEN COALESCE(vd.trial_conversions_monthly, 0) ELSE 0 END AS vimeo_trial_monthly
      , CASE WHEN uf.platform_day_rn = 1 THEN COALESCE(vd.trial_conversions_yearly, 0) ELSE 0 END  AS vimeo_trial_yearly
      , CASE WHEN uf.platform_day_rn = 1 THEN COALESCE(vd.trial_conversions_unknown, 0) ELSE 0 END AS vimeo_trial_unknown
      FROM (
      SELECT f.*,
      ROW_NUMBER() OVER (PARTITION BY f.period, f.platform, f.entry_day ORDER BY f.anonymous_id) AS platform_day_rn
      FROM user_funnel f
      ) uf
      LEFT JOIN vimeo_daily vd
      ON  vd.period   = uf.period
      AND vd.platform = uf.platform
      AND vd.conv_day = uf.entry_day
      ),

      -- One row per funnel step + OVERALL, so steps can be rows in a table or chart
      steps AS (
      SELECT 1 AS step_number, 'App Installed / Landing Page Visit' AS step_name UNION ALL
      SELECT 2, 'Product Viewed (Web only)'                                     UNION ALL
      SELECT 3, 'Plan Chosen / Signed Up'                                       UNION ALL
      SELECT 4, 'Order Completed'                                               UNION ALL
      SELECT 5, 'OVERALL: Entry -> Order'
      ),

      -- Funnel rows (one per user per step)
      funnel_rows AS (
      SELECT
      ud.user_pk || '|' || CAST(s.step_number AS VARCHAR) AS pk
      , ud.*
      , s.step_number
      , s.step_name
      , CASE WHEN s.step_number = 1 THEN ud.vimeo_trial_conversions ELSE 0 END AS vimeo_trial_conversions_s1
      , CASE WHEN s.step_number = 1 THEN ud.vimeo_trial_monthly ELSE 0 END     AS vimeo_trial_monthly_s1
      , CASE WHEN s.step_number = 1 THEN ud.vimeo_trial_yearly ELSE 0 END      AS vimeo_trial_yearly_s1
      , CASE WHEN s.step_number = 1 THEN ud.vimeo_trial_unknown ELSE 0 END     AS vimeo_trial_unknown_s1
      -- Did this user reach this step?
      , CASE s.step_number
      WHEN 1 THEN 1
      WHEN 2 THEN CASE WHEN ud.signup_viewed_at   IS NOT NULL THEN 1 ELSE 0 END
      WHEN 3 THEN CASE WHEN ud.plan_chosen_at     IS NOT NULL THEN 1 ELSE 0 END
      ELSE        CASE WHEN ud.order_completed_at IS NOT NULL THEN 1 ELSE 0 END
      END AS reached_flag
      -- Did this user reach the previous step? (steps 2-4 only)
      , CASE s.step_number
      WHEN 2 THEN CASE WHEN ud.platform = 'Web' THEN 1 ELSE 0 END
      WHEN 3 THEN CASE WHEN ud.platform <> 'Web' OR ud.signup_viewed_at IS NOT NULL THEN 1 ELSE 0 END
      WHEN 4 THEN CASE WHEN ud.plan_chosen_at   IS NOT NULL THEN 1 ELSE 0 END
      ELSE 0
      END AS prev_flag
      -- Hours from the previous step (OVERALL = entry -> order)
      , CASE s.step_number
      WHEN 2 THEN DATEDIFF(minute, ud.entry_at,         ud.signup_viewed_at)   / 60.0
      WHEN 3 THEN DATEDIFF(minute, CASE WHEN ud.platform <> 'Web' THEN ud.entry_at ELSE ud.signup_viewed_at END, ud.plan_chosen_at) / 60.0
      WHEN 4 THEN DATEDIFF(minute, ud.plan_chosen_at,   ud.order_completed_at) / 60.0
      WHEN 5 THEN DATEDIFF(minute, ud.entry_at,         ud.order_completed_at) / 60.0
      END AS hours_from_prev
      FROM user_days ud
      CROSS JOIN steps s
      )

      SELECT fr.*
      , CAST(NULL AS VARCHAR(256)) AS spend_source
      , CAST(NULL AS VARCHAR(256)) AS spend_channel
      , CAST(NULL AS VARCHAR(512)) AS spend_campaign
      , CAST(NULL AS FLOAT)        AS spend
      FROM funnel_rows fr

      UNION ALL

      -- Marketing spend rows: one per period, day, channel and campaign. They carry
      -- no user, so every user count ignores them; Entry Date and Day of Period are
      -- set to the spend day so spend lines up with the funnel by day.
      SELECT
      'spend|' || sr.period || '|' || TO_CHAR(sr.spend_date, 'YYYY-MM-DD') || '|'
      || COALESCE(sr.spend_source, '') || '|' || COALESCE(sr.spend_channel, '') || '|' || COALESCE(sr.spend_campaign, '') AS pk
      , CAST(NULL AS VARCHAR(512)) AS user_pk
      , CAST(NULL AS VARCHAR(32))  AS platform
      , CAST(NULL AS VARCHAR(32))  AS platform_group
      , CAST(NULL AS VARCHAR(512)) AS anonymous_id
      , sr.period           AS period
      , sr.spend_date       AS entry_at
      , CAST(NULL AS TIMESTAMP) AS entry_day   -- keeps spend rows out of daily-average day counts
      , CAST(NULL AS VARCHAR(512)), CAST(NULL AS VARCHAR(512)), CAST(NULL AS VARCHAR(512)), CAST(NULL AS VARCHAR(512)), CAST(NULL AS VARCHAR(512))
      , CAST(NULL AS VARCHAR(64))
      , CAST(NULL AS TIMESTAMP), CAST(NULL AS TIMESTAMP), CAST(NULL AS TIMESTAMP)
      , CAST(NULL AS VARCHAR(320)), CAST(NULL AS VARCHAR(256)), CAST(NULL AS TIMESTAMP)
      , CAST(NULL AS VARCHAR(16))                                             -- order_type
      , CAST(NULL AS VARCHAR(16))                                             -- plan_frequency
      , CAST(NULL AS FLOAT)                                                   -- est_monthly_share
      , CAST(NULL AS VARCHAR(2048))                                           -- user_agent
      , CAST(NULL AS VARCHAR(32))                                             -- bundle_type
      , CAST(NULL AS VARCHAR(1024))                                           -- landing_path
      , CAST(NULL AS BIGINT)                                                         -- platform_day_rn
      , DATEDIFF(day, DATE_TRUNC('day', sr.period_start), sr.spend_date) + 1   -- day_of_period
      , CAST(NULL AS BIGINT), CAST(NULL AS BIGINT), CAST(NULL AS BIGINT)
      , CAST(NULL AS BIGINT), CAST(NULL AS BIGINT), CAST(NULL AS BIGINT)
      , CAST(NULL AS BIGINT), CAST(NULL AS BIGINT), CAST(NULL AS BIGINT)
      , CAST(NULL AS BIGINT), CAST(NULL AS BIGINT), CAST(NULL AS BIGINT)            -- day_web_entries_all / group / platform
      , CAST(NULL AS BIGINT), CAST(NULL AS BIGINT), CAST(NULL AS BIGINT)            -- day_pre_plan_all / group / platform
      , CAST(NULL AS BIGINT)                                                         -- vimeo_trial_conversions
      , CAST(NULL AS BIGINT), CAST(NULL AS BIGINT), CAST(NULL AS BIGINT)            -- vimeo_trial_monthly / yearly / unknown
      , 1                                                                     -- step_number (kept on step 1)
      , 'App Installed / Landing Page Visit'                                  -- step_name
      , CAST(NULL AS BIGINT)                                                         -- vimeo_trial_conversions_s1
      , CAST(NULL AS BIGINT), CAST(NULL AS BIGINT), CAST(NULL AS BIGINT)            -- vimeo_trial_*_s1
      , CAST(NULL AS INTEGER), CAST(NULL AS INTEGER), CAST(NULL AS FLOAT)                          -- reached_flag, prev_flag, hours_from_prev
      , sr.spend_source
      , sr.spend_channel
      , sr.spend_campaign
      , sr.spend::FLOAT
      FROM spend_rows sr
      ;;
  }

  # ---------------------------------------------------------------------------
  # Business dimensions
  # ---------------------------------------------------------------------------

  dimension: platform {
    label: "Platform"
    description: "Where the user entered the funnel: iOS app, Android app, a Connected TV app (Roku, Amazon Fire TV, Vizio TV), or Web (upfaithandfamily.com marketing site). Use to filter or break down any metric by platform. Also called: device, channel, app vs web, CTV."
    type: string
    sql: ${TABLE}.platform ;;
    suggestions: ["iOS", "Android", "Roku", "Amazon Fire TV", "Vizio TV", "Web"]
  }

  dimension: platform_group {
    label: "Platform Group"
    description: "Mobile App (iOS and Android combined), Connected TV (Roku, Amazon Fire TV and Vizio TV combined) or Web. Use when the question is about mobile, TV apps or the website overall. Also called: app vs web, mobile vs TV vs web, CTV, OTT, smart TV."
    type: string
    sql: ${TABLE}.platform_group ;;
    suggestions: ["Mobile App", "Connected TV", "Web"]
  }

  dimension: period {
    label: "Period"
    description: "Current or Prior, based on the Current Period and Prior Period filters. Pivot or group by this to compare any metric between the two periods."
    type: string
    sql: ${TABLE}.period ;;
    order_by_field: period_sort
    suggestions: ["Current", "Prior"]
  }

  dimension: step_number {
    label: "Funnel Step Number"
    description: "Order of the funnel step: 1 Entry, 2 Product Viewed (Web only; apps skip this step), 3 Plan Chosen / Signed Up, 4 Order Completed, 5 OVERALL (entry to order)."
    type: number
    sql: ${TABLE}.step_number ;;
    value_format_name: id
  }

  dimension: step_name {
    label: "Funnel Step"
    description: "Name of the funnel step. Required for all 'Funnel Step' metrics. Steps: App Installed / Landing Page Visit, Product Viewed (Web only; apps go straight from install to Plan Chosen), Plan Chosen / Signed Up, Order Completed, and OVERALL: Entry -> Order. Also called: stage, funnel stage, checkout step."
    type: string
    sql: ${TABLE}.step_name ;;
    order_by_field: step_number
    suggestions: ["App Installed / Landing Page Visit", "Product Viewed (Web only)",
      "Plan Chosen / Signed Up", "Order Completed", "OVERALL: Entry -> Order"]
  }

  dimension_group: entry {
    label: "Entry"
    description: "When the user entered the funnel: app install time (iOS, Android, Connected TV) or first landing page visit (Web). Use for daily or weekly trends. Also called: install date, visit date, sign-up start date."
    type: time
    timeframes: [raw, time, date, week, month, day_of_week]
    sql: ${TABLE}.entry_at ;;
  }

  dimension: day_of_period {
    label: "Day of Period"
    description: "Day number within the period, where 1 is the first day. Use as the x-axis to overlay Current and Prior day by day."
    type: number
    sql: ${TABLE}.day_of_period ;;
    value_format_name: id
  }

  dimension: converted {
    label: "Converted"
    description: "Yes if the user completed an order (subscription purchase) within the attribution window. Also called: subscribed, purchased, converted user."
    type: yesno
    sql: ${TABLE}.order_completed_at IS NOT NULL ;;
  }
  # ---------------------------------------------------------------------------
  # Trial to paid
  # ---------------------------------------------------------------------------

  dimension: customer_email {
    group_label: "Trial to Paid"
    label: "Customer Email"
    description: "Email on the user's first Order Completed event (lowercased). Used to match Web orders to Chargebee payments; app orders usually have no email because registration happens after payment. Personal data: use only for user-level drill-downs."
    type: string
    sql: ${TABLE}.customer_email ;;
    tags: ["pii", "email"]
  }

  dimension: user_id {
    group_label: "Trial to Paid"
    label: "Customer User ID"
    description: "Segment user_id on the user's first Order Completed event. Used to match mobile and Connected TV orders to Vimeo OTT trial-converted events. Use only for user-level drill-downs."
    type: string
    sql: ${TABLE}.user_id ;;
    tags: ["pii"]
  }

  dimension: free_trial_order {
    group_label: "Trial to Paid"
    label: "Free Trial Order"
    description: "Yes if the order was completed before 2026-09-09, when sign-ups started with a 7-day free trial. Use with Became Paying Customer to see how many free-trial sign-ups converted to paid. Also called: trial sign-up, trial start."
    type: yesno
    sql: ${TABLE}.order_completed_at < '2026-09-09' AND COALESCE(${TABLE}.order_type, '') <> 'Rejoin' ;;
  }

  dimension: order_type {
    group_label: "Trial to Paid"
    label: "Customer Type"
    description: "Net New or Rejoin for users who ordered. Net New = first-time subscriber; Rejoin = a returning customer re-subscribing. Apps: iOS, Android and Fire TV from the order's purchase context (subscription = Net New, reactivation = Rejoin); Roku and Vizio TV from the order's view (Roku account_creation / Vizio plan_selection = Net New, renewal_gate = Rejoin). Web: Order Completed = Net New, Order Resubscribed = Rejoin. Unknown = app order with no purchase context. Rejoins pay at the order and never count as free trials. Group by this, or use the Net New Conversions and Rejoin Conversions measures; filtering on it removes users who did not order, which changes rates. Also called: new vs returning, net new customers, rejoins, reactivations, win-backs."
    type: string
    sql: ${TABLE}.order_type ;;
    suggestions: ["Net New", "Rejoin", "Unknown"]
  }

  dimension: vizio_plan_weight {
    hidden: yes
    type: number
    description: "Vizio TV only: the share of a Vizio order counted toward the plan(s) selected in Plan Frequency Filter, using the monthly/yearly mix of all other platforms in the same period."
    sql:
      CASE WHEN ${TABLE}.platform = 'Vizio TV' THEN
        COALESCE(
            CASE WHEN {% condition plan_frequency_filter %} 'Monthly' {% endcondition %} THEN ${TABLE}.est_monthly_share ELSE 0 END
          + CASE WHEN {% condition plan_frequency_filter %} 'Yearly'  {% endcondition %} THEN 1 - ${TABLE}.est_monthly_share ELSE 0 END
        , 0)
      END ;;
  }

  dimension: plan_frequency {
    group_label: "Trial to Paid"
    label: "Plan Frequency"
    description: "Billing plan of the user's order: Monthly or Yearly. Apps: from the product SKU (any SKU containing monthly or yearly, e.g. upfaithmonthly or com.upfaithandfamily.yearly). Web: from the order value (5.99 = Monthly, 59.99 = Yearly). Unknown when the plan is not recorded (web rejoins and all Vizio TV orders, which have no product SKU yet). With Plan Frequency Filter set, Vizio TV orders are estimated from the other platforms' monthly/yearly mix. Group by this to split conversions; to filter while keeping all entries, use Plan Frequency Filter. When grouped by this field, the aggregate app trial conversions are left out of Paying Customers and Trials Converted to Paid (they can't be placed on individual users); use Plan Frequency Filter instead to see them by plan. Also called: plan, billing period, monthly vs annual."
    type: string
    sql: ${TABLE}.plan_frequency ;;
    suggestions: ["Monthly", "Yearly", "Unknown"]
  }


  dimension: signup_offer {
    group_label: "Trial to Paid"
    label: "Sign-Up Offer"
    description: "Offer in place when the user ordered: Free Trial (7-day trial, orders before 2026-09-09), Paid Only (no-trial test, orders on/after 2026-09-09), or Rejoin (returning customer, paid at the order). Blank if the user did not order. Use to compare the trial and paid-only tests. Also called: offer, trial vs paid, test group."
    type: string
    sql: CASE WHEN ${TABLE}.order_completed_at IS NULL THEN NULL
              WHEN ${TABLE}.order_type = 'Rejoin' THEN 'Rejoin'
              WHEN ${TABLE}.order_completed_at < '2026-09-09' THEN 'Free Trial'
              ELSE 'Paid Only' END ;;
    suggestions: ["Free Trial", "Paid Only", "Rejoin"]
  }

  dimension: became_paying {
    group_label: "Trial to Paid"
    label: "Became Paying Customer"
    description: "Yes if the user became a paying customer. Free-trial orders: Web only, a Chargebee payment_succeeded (matched by email) within 10 days of the order. Mobile and Connected TV trial conversions can't be tied to individual users and are counted in aggregate in the Trial to Paid measures instead, so this is No for app trial orders. Paid-only orders (on/after 2026-09-09): always yes, because the order is the payment. Also called: converted to paid, paid subscriber."
    type: yesno
    sql: ${TABLE}.paid_at IS NOT NULL ;;
  }

  dimension_group: paid {
    group_label: "Trial to Paid"
    label: "Paid"
    description: "When the user became a paying customer: the first matching paid event after a free-trial order, or the order itself for paid-only orders."
    type: time
    timeframes: [raw, date, week, month]
    sql: ${TABLE}.paid_at ;;
  }

  dimension: days_order_to_paid {
    group_label: "Trial to Paid"
    label: "Days from Order to Paid"
    description: "Days between a free-trial order (trial start) and the first paid event. 0 for paid-only orders."
    type: number
    sql: DATEDIFF(day, ${TABLE}.order_completed_at, ${TABLE}.paid_at) ;;
  }


  dimension: anonymous_id {
    label: "Anonymous ID"
    description: "Segment anonymous ID of the user. Use only for user-level drill-downs."
    type: string
    sql: ${TABLE}.anonymous_id ;;
  }

  # ---------------------------------------------------------------------------
  # Web campaign (UTM) dimensions - for grouping and breakdowns
  # From the user's first marketing-site page view in the period (first touch).
  # can_filter: no, so filtering always goes through the Web Campaign Filters
  # above, which keep iOS, Android and Connected TV users in the results.
  # ---------------------------------------------------------------------------

  dimension: campaign_source {
    group_label: "Web Campaign (UTM)"
    label: "Campaign Source"
    description: "utm_source of the visit that brought the user to the marketing site (Segment context_campaign_source), e.g. google, facebook, hubspot. Web only (mobile and CTV app users are blank). Group by this; to filter, use the Web Campaign Filters. Also called: UTM source, traffic source, referrer source."
    type: string
    sql: ${TABLE}.campaign_source ;;
    can_filter: no
  }

  dimension: campaign_name {
    group_label: "Web Campaign (UTM)"
    label: "Campaign Name"
    description: "utm_campaign of the visit that brought the user to the marketing site (Segment context_campaign_name). Web only (mobile and CTV app users are blank). Group by this; to filter, use the Web Campaign Filters. Also called: UTM campaign, campaign, ad campaign."
    type: string
    sql: ${TABLE}.campaign_name ;;
    can_filter: no
  }

  dimension: campaign_medium {
    group_label: "Web Campaign (UTM)"
    label: "Campaign Medium"
    description: "utm_medium of the arriving visit (Segment context_campaign_medium), e.g. cpc, email, social. Web only (mobile and CTV app users are blank). Group by this; to filter, use the Web Campaign Filters. Also called: UTM medium, channel type."
    type: string
    sql: ${TABLE}.campaign_medium ;;
    can_filter: no
  }

  dimension: campaign_content {
    group_label: "Web Campaign (UTM)"
    label: "Campaign Content"
    description: "utm_content of the arriving visit (Segment context_campaign_content), usually the ad or creative variant. Web only (mobile and CTV app users are blank). Group by this; to filter, use the Web Campaign Filters. Also called: UTM content, ad variant, creative."
    type: string
    sql: ${TABLE}.campaign_content ;;
    can_filter: no
  }

  dimension: campaign_term {
    group_label: "Web Campaign (UTM)"
    label: "Campaign Term"
    description: "utm_term of the arriving visit (Segment context_campaign_term), usually the paid search keyword. Web only (mobile and CTV app users are blank). Group by this; to filter, use the Web Campaign Filters. Also called: UTM term, keyword."
    type: string
    sql: ${TABLE}.campaign_term ;;
    can_filter: no
  }

  dimension: marketing_platform {
    group_label: "Web Campaign (UTM)"
    label: "Marketing Platform"
    description: "Normalized marketing platform for the visit that brought a web user to the site, based on Campaign Source, Medium and Name: Google Search, Google PMax, Google Display, YouTube, Meta Ads, Bing Ads, HubSpot, UPtv Digital, ChatGPT, Organic Search, Organic Social, Others, Unknown. iOS and Android users show as Mobile App (no UTM); Connected TV users show as Connected TV (no UTM). Group by this; to filter, use the Marketing Platform Filter. Also called: channel, ad platform, traffic channel."
    type: string
    sql: ${TABLE}.marketing_platform ;;
    can_filter: no
  }

  # ---------------------------------------------------------------------------
  # Marketing spend dimensions (spend rows only; blank on funnel rows)
  # ---------------------------------------------------------------------------

  dimension: spend_source {
    group_label: "Marketing Spend"
    label: "Marketing Source"
    description: "Platform or site the spend was bought on: Google Ads, Meta Ads, or the channel entered in Looker (e.g. TikTok, Pinterest, Apple Search Ads, Banner | Fox, CTV | Fox, iHeart). Use to stack or break down Marketing Spend. Use only with spend measures; funnel users have no source here. Also called: ad platform, media platform, spend source, site."
    type: string
    sql: ${TABLE}.spend_source ;;
  }

  dimension: spend_channel {
    group_label: "Marketing Spend"
    label: "Marketing Channel"
    description: "Detailed channel the spend belongs to: Facebook, each Google Ads campaign (as in the daily_spend view), and channels entered in Looker. For a cleaner platform-level view use Marketing Source. Use only with spend measures; funnel users have no channel here."
    type: string
    sql: ${TABLE}.spend_channel ;;
  }

  dimension: spend_campaign {
    group_label: "Marketing Spend"
    label: "Marketing Campaign"
    description: "Ad campaign the spend belongs to (Facebook and Google Ads). Use only with spend measures."
    type: string
    sql: ${TABLE}.spend_campaign ;;
  }

  # ---------------------------------------------------------------------------
  # Device (from the browser user agent) and bundles - Web
  # ---------------------------------------------------------------------------

  dimension: device_name {
    group_label: "Device"
    label: "Device Name"
    description: "Device the person used. Web: read from the browser user agent (context_user_agent) of their first site visit in the period: iPhone, iPad, Android Phone, Android Tablet, Mac, Windows PC, Chromebook, Linux PC, Smart TV / Streaming Device, Other or Unknown. Apps show as their app (e.g. iOS App, Roku App). Filtering to a web device limits results to web visitors on that device. Also called: device, device type, phone vs desktop."
    type: string
    sql: CASE
        WHEN ${TABLE}.platform IS NULL THEN NULL
        WHEN ${TABLE}.platform <> 'Web' THEN ${TABLE}.platform || ' App'
        WHEN ${TABLE}.user_agent IS NULL OR ${TABLE}.user_agent = '' THEN 'Unknown'
        WHEN ${TABLE}.user_agent ILIKE '%iPad%'                                   THEN 'iPad'
        WHEN ${TABLE}.user_agent ILIKE '%iPhone%' OR ${TABLE}.user_agent ILIKE '%iPod%' THEN 'iPhone'
        WHEN ${TABLE}.user_agent ILIKE '%SmartTV%' OR ${TABLE}.user_agent ILIKE '%SMART-TV%'
          OR ${TABLE}.user_agent ILIKE '%Tizen%'   OR ${TABLE}.user_agent ILIKE '%Web0S%'
          OR ${TABLE}.user_agent ILIKE '%AFT%'     OR ${TABLE}.user_agent ILIKE '%CrKey%'  THEN 'Smart TV / Streaming Device'
        WHEN ${TABLE}.user_agent ILIKE '%Android%' AND ${TABLE}.user_agent ILIKE '%Mobile%' THEN 'Android Phone'
        WHEN ${TABLE}.user_agent ILIKE '%Android%'                                THEN 'Android Tablet'
        WHEN ${TABLE}.user_agent ILIKE '%CrOS%'                                   THEN 'Chromebook'
        WHEN ${TABLE}.user_agent ILIKE '%Macintosh%'                              THEN 'Mac'
        WHEN ${TABLE}.user_agent ILIKE '%Windows%'                                THEN 'Windows PC'
        WHEN ${TABLE}.user_agent ILIKE '%Linux%'                                  THEN 'Linux PC'
        ELSE 'Other'
      END ;;
    suggestions: ["iPhone", "iPad", "Android Phone", "Android Tablet", "Mac", "Windows PC", "Chromebook", "Linux PC",
      "Smart TV / Streaming Device", "Other", "Unknown", "iOS App", "Android App", "Roku App", "Amazon Fire TV App", "Vizio TV App"]
  }

  dimension: device_category {
    group_label: "Device"
    label: "Device Category"
    description: "Mobile, Tablet, Desktop, TV or App, grouped from Device Name. Web only for Mobile / Tablet / Desktop / TV. Also called: mobile vs desktop."
    type: string
    sql:
      CASE
        WHEN ${device_name} IS NULL THEN NULL
        WHEN ${device_name} IN ('iPhone', 'Android Phone')                     THEN 'Mobile'
        WHEN ${device_name} IN ('iPad', 'Android Tablet')                      THEN 'Tablet'
        WHEN ${device_name} IN ('Mac', 'Windows PC', 'Chromebook', 'Linux PC') THEN 'Desktop'
        WHEN ${device_name} = 'Smart TV / Streaming Device'                     THEN 'TV'
        WHEN ${device_name} LIKE '% App'                                        THEN 'App'
        ELSE 'Other / Unknown'
      END ;;
    suggestions: ["Mobile", "Tablet", "Desktop", "TV", "App", "Other / Unknown"]
  }

  dimension: user_agent {
    group_label: "Device"
    label: "User Agent (Raw)"
    description: "Raw browser user agent string from the first site visit (Web only). For troubleshooting Device Name."
    type: string
    sql: ${TABLE}.user_agent ;;
  }

  dimension: bundle_type {
    group_label: "Bundles (Web)"
    label: "Bundle Type"
    description: "Bundle on a web order, from the Chargebee subscriptions created for the customer's email around the order: UP Entertainment Bundle (UPFF + GaitherTV+ + Minno), GaitherTV+ Bundle (UPFF + GaitherTV+), Minno Bundle (UPFF + Minno), GaitherTV+ Minno Bundle, or No Bundle. Unmatched = web order with no Chargebee subscription found. App orders show App (no bundles). Blank for users who did not order. For display and drill-downs; to focus on one bundle use Bundle Type Filter, and for charts use the per-bundle measures. Filtering or pivoting on this field makes every bundle rate read 100%, so it cannot be used as a filter. Also called: bundle, upsell, package."
    can_filter: no
    type: string
    sql: ${TABLE}.bundle_type ;;
    suggestions: ["UP Entertainment Bundle", "GaitherTV+ Bundle", "Minno Bundle", "GaitherTV+ Minno Bundle", "No Bundle", "Unmatched", "App (no bundles)"]
  }

  dimension: is_bundle {
    group_label: "Bundles (Web)"
    label: "Bundle Order"
    description: "Yes if the web order included a bundle."
    can_filter: no
    type: yesno
    sql: ${TABLE}.bundle_type LIKE '%Bundle' AND ${TABLE}.bundle_type <> 'No Bundle' ;;
  }

  # ---------------------------------------------------------------------------
  # Landing pages and traffic type (Web)
  # ---------------------------------------------------------------------------

  dimension: landing_page {
    group_label: "Landing Pages (Web)"
    label: "Landing Page"
    description: "First page a web visitor viewed in the period (their landing page), e.g. /stream/, /, /plans/, /heartland/. Web only. For display and grouping; to measure the share of traffic on chosen pages use Landing Page Filter with Landing Page Share (filtering on this field would make the share read 100%). Also called: entry page, landing URL, first page."
    type: string
    can_filter: no
    sql: ${TABLE}.landing_path ;;
  }

  dimension: traffic_type {
    group_label: "Landing Pages (Web)"
    label: "Traffic Type"
    description: "How a web visitor arrived, grouped from Marketing Platform: Paid (Google Search, Google PMax, Google Display, YouTube, Meta Ads, Bing Ads), Owned (HubSpot email, UPtv Digital), Organic (Organic Search, Organic Social, ChatGPT), or Direct / Unknown (no UTM, Others, Unknown). App users show as App. Use with Landing Page Share to see whether landing pages are reached through paid campaigns or organically/directly. Also called: paid vs organic, traffic source, acquisition channel."
    type: string
    sql:
      CASE
        WHEN ${TABLE}.platform IS NULL THEN NULL
        WHEN ${TABLE}.platform <> 'Web' THEN 'App'
        WHEN ${TABLE}.marketing_platform IN ('Google Search', 'Google PMax', 'Google Display', 'YouTube', 'Meta Ads', 'Bing Ads') THEN 'Paid'
        WHEN ${TABLE}.marketing_platform IN ('HubSpot', 'UPtv Digital')                 THEN 'Owned'
        WHEN ${TABLE}.marketing_platform IN ('Organic Search', 'Organic Social', 'ChatGPT') THEN 'Organic'
        ELSE 'Direct / Unknown'
      END ;;
    suggestions: ["Paid", "Owned", "Organic", "Direct / Unknown", "App"]
  }

  # ---------------------------------------------------------------------------
  # Hidden helper fields (not shown to users or to Conversational Analytics)
  # ---------------------------------------------------------------------------

  dimension: pk {
    primary_key: yes
    hidden: yes
    type: string
    sql: ${TABLE}.pk ;;
  }

  dimension: user_pk {
    hidden: yes
    type: string
    sql: ${TABLE}.user_pk ;;
  }

  dimension: period_sort {
    hidden: yes
    type: number
    sql: CASE WHEN ${TABLE}.period = 'Prior' THEN 1 ELSE 2 END ;;
  }

  dimension_group: signup_viewed {
    hidden: yes
    type: time
    timeframes: [raw, time]
    sql: ${TABLE}.signup_viewed_at ;;
  }

  dimension_group: plan_chosen {
    hidden: yes
    type: time
    timeframes: [raw, time]
    sql: ${TABLE}.plan_chosen_at ;;
  }

  dimension_group: order_completed {
    hidden: yes
    type: time
    timeframes: [raw, time]
    sql: ${TABLE}.order_completed_at ;;
  }

  dimension: reached_flag {
    hidden: yes
    type: number
    sql: ${TABLE}.reached_flag ;;
  }

  dimension: prev_flag {
    hidden: yes
    type: number
    sql: ${TABLE}.prev_flag ;;
  }

  dimension: hours_from_prev {
    hidden: yes
    type: number
    sql: ${TABLE}.hours_from_prev ;;
  }

  # Average daily helpers: pick the day-level count that matches how the query
  # is sliced (Platform > Platform Group > all platforms).
  dimension: day_entries {
    hidden: yes
    type: number
    sql:
      {% if upff_signup_funnel.platform._is_selected or upff_signup_funnel.platform._is_filtered %} ${TABLE}.day_entries_platform
      {% elsif upff_signup_funnel.platform_group._is_selected or upff_signup_funnel.platform_group._is_filtered %} ${TABLE}.day_entries_group
      {% else %} ${TABLE}.day_entries_all {% endif %} ;;
  }

  dimension: day_signup_viewed {
    hidden: yes
    type: number
    sql:
      {% if upff_signup_funnel.platform._is_selected or upff_signup_funnel.platform._is_filtered %} ${TABLE}.day_signup_viewed_platform
      {% elsif upff_signup_funnel.platform_group._is_selected or upff_signup_funnel.platform_group._is_filtered %} ${TABLE}.day_signup_viewed_group
      {% else %} ${TABLE}.day_signup_viewed_all {% endif %} ;;
  }

  dimension: day_plan_chosen {
    hidden: yes
    type: number
    sql:
      {% if upff_signup_funnel.platform._is_selected or upff_signup_funnel.platform._is_filtered %} ${TABLE}.day_plan_chosen_platform
      {% elsif upff_signup_funnel.platform_group._is_selected or upff_signup_funnel.platform_group._is_filtered %} ${TABLE}.day_plan_chosen_group
      {% else %} ${TABLE}.day_plan_chosen_all {% endif %} ;;
  }

  dimension: day_web_entries {
    hidden: yes
    type: number
    description: "Same-day web entries, the users eligible for step 2 (Product Viewed)."
    sql:
      {% if upff_signup_funnel.platform._is_selected or upff_signup_funnel.platform._is_filtered %} ${TABLE}.day_web_entries_platform
      {% elsif upff_signup_funnel.platform_group._is_selected or upff_signup_funnel.platform_group._is_filtered %} ${TABLE}.day_web_entries_group
      {% else %} ${TABLE}.day_web_entries_all {% endif %} ;;
  }

  dimension: day_pre_plan {
    hidden: yes
    type: number
    description: "Same-day users eligible for Plan Chosen: web users who reached Product Viewed plus all app users (apps have no step 2)."
    sql:
      {% if upff_signup_funnel.platform._is_selected or upff_signup_funnel.platform._is_filtered %} ${TABLE}.day_pre_plan_platform
      {% elsif upff_signup_funnel.platform_group._is_selected or upff_signup_funnel.platform_group._is_filtered %} ${TABLE}.day_pre_plan_group
      {% else %} ${TABLE}.day_pre_plan_all {% endif %} ;;
  }

  dimension: day_prev_count {
    hidden: yes
    type: number
    sql:
      CASE ${TABLE}.step_number
        WHEN 2 THEN NULLIF(${day_web_entries}, 0)
        WHEN 3 THEN ${day_pre_plan}
        WHEN 4 THEN ${day_plan_chosen}
      END ;;
  }

  dimension: day_key {
    hidden: yes
    type: string
    sql:
      {% if upff_signup_funnel.platform._is_selected or upff_signup_funnel.platform._is_filtered %}
        ${TABLE}.period || '|' || ${TABLE}.platform || '|' || CAST(${TABLE}.entry_day AS VARCHAR)
      {% elsif upff_signup_funnel.platform_group._is_selected or upff_signup_funnel.platform_group._is_filtered %}
        ${TABLE}.period || '|' || ${TABLE}.platform_group || '|' || CAST(${TABLE}.entry_day AS VARCHAR)
      {% else %}
        ${TABLE}.period || '|' || CAST(${TABLE}.entry_day AS VARCHAR)
      {% endif %} ;;
  }

  # ---------------------------------------------------------------------------
  # Headline metrics - Current period (no Funnel Step needed)
  # ---------------------------------------------------------------------------

  measure: entries_current {
    group_label: "Headline Metrics"
    label: "Entries (Current Period)"
    description: "Number of users who entered the funnel in the current period: app installs (iOS, Android, Connected TV) plus landing page visitors (Web). Also called: installs, visitors, traffic, top of funnel."
    type: count_distinct
    sql: ${user_pk} ;;
    filters: [period: "Current"]
    value_format_name: decimal_0
  }

  measure: conversions_current {
    group_label: "Headline Metrics"
    label: "Conversions (Current Period)"
    description: "Number of users from the current period who completed an order within the attribution window. Also called: sign-ups, subscriptions, orders, purchases, new subscribers."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Current' AND ${TABLE}.order_completed_at IS NOT NULL AND {% if upff_signup_funnel.plan_frequency_filter._is_filtered %} ${TABLE}.platform <> 'Vizio TV' AND {% endif %} {% condition plan_frequency_filter %} ${TABLE}.plan_frequency {% endcondition %} THEN ${user_pk} END)
      {% if upff_signup_funnel.plan_frequency_filter._is_filtered %} + COALESCE(SUM(CASE WHEN ${TABLE}.period = 'Current' AND ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.step_number = 1 AND ${TABLE}.platform = 'Vizio TV' THEN ${vizio_plan_weight} END), 0) {% endif %} ;;
    value_format_name: decimal_0
  }

  measure: effective_conversion_current {
    group_label: "Headline Metrics"
    label: "Conversion Rate (Current Period)"
    description: "Effective entry-to-order conversion rate for the current period: conversions divided by entries (pooled across all days). For Web this is marketing-site visit to order. This is the main conversion rate. Also called: effective conversion rate, overall conversion rate, sign-up rate, install-to-subscription rate."
    type: number
    sql: 1.0 * ${conversions_current} / NULLIF(${entries_current}, 0) ;;
    value_format_name: percent_2
  }

  measure: avg_daily_effective_conversion_current {
    group_label: "Headline Metrics"
    label: "Average Daily Conversion Rate (Current Period)"
    description: "Average of each day's entry-to-order conversion rate in the current period, with every day weighted equally. Use when asked for a typical day or the average daily rate; otherwise prefer Conversion Rate (Current Period)."
    type: number
    sql:
      SUM(CASE WHEN ${TABLE}.step_number = 1 AND ${TABLE}.period = 'Current' AND ${TABLE}.order_completed_at IS NOT NULL
               THEN 1.0 / ${day_entries} ELSE 0 END)
      / NULLIF(COUNT(DISTINCT CASE WHEN ${TABLE}.step_number = 1 AND ${TABLE}.period = 'Current' THEN ${day_key} END), 0) ;;
    value_format_name: percent_2
  }

  # ---------------------------------------------------------------------------
  # Headline metrics - Prior period (no Funnel Step needed)
  # ---------------------------------------------------------------------------

  measure: entries_prior {
    group_label: "Headline Metrics"
    label: "Entries (Prior Period)"
    description: "Number of users who entered the funnel in the prior period: app installs (iOS, Android, Connected TV) plus landing page visitors (Web). Also called: installs, visitors, traffic, top of funnel."
    type: count_distinct
    sql: ${user_pk} ;;
    filters: [period: "Prior"]
    value_format_name: decimal_0
  }

  measure: conversions_prior {
    group_label: "Headline Metrics"
    label: "Conversions (Prior Period)"
    description: "Number of users from the prior period who completed an order within the attribution window. Also called: sign-ups, subscriptions, orders, purchases, new subscribers."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Prior' AND ${TABLE}.order_completed_at IS NOT NULL AND {% if upff_signup_funnel.plan_frequency_filter._is_filtered %} ${TABLE}.platform <> 'Vizio TV' AND {% endif %} {% condition plan_frequency_filter %} ${TABLE}.plan_frequency {% endcondition %} THEN ${user_pk} END)
      {% if upff_signup_funnel.plan_frequency_filter._is_filtered %} + COALESCE(SUM(CASE WHEN ${TABLE}.period = 'Prior' AND ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.step_number = 1 AND ${TABLE}.platform = 'Vizio TV' THEN ${vizio_plan_weight} END), 0) {% endif %} ;;
    value_format_name: decimal_0
  }

  measure: effective_conversion_prior {
    group_label: "Headline Metrics"
    label: "Conversion Rate (Prior Period)"
    description: "Effective entry-to-order conversion rate for the prior period: conversions divided by entries (pooled across all days). For Web this is marketing-site visit to order. This is the main conversion rate. Also called: effective conversion rate, overall conversion rate, sign-up rate, install-to-subscription rate."
    type: number
    sql: 1.0 * ${conversions_prior} / NULLIF(${entries_prior}, 0) ;;
    value_format_name: percent_2
  }

  measure: avg_daily_effective_conversion_prior {
    group_label: "Headline Metrics"
    label: "Average Daily Conversion Rate (Prior Period)"
    description: "Average of each day's entry-to-order conversion rate in the prior period, with every day weighted equally. Use when asked for a typical day or the average daily rate; otherwise prefer Conversion Rate (Prior Period)."
    type: number
    sql:
      SUM(CASE WHEN ${TABLE}.step_number = 1 AND ${TABLE}.period = 'Prior' AND ${TABLE}.order_completed_at IS NOT NULL
               THEN 1.0 / ${day_entries} ELSE 0 END)
      / NULLIF(COUNT(DISTINCT CASE WHEN ${TABLE}.step_number = 1 AND ${TABLE}.period = 'Prior' THEN ${day_key} END), 0) ;;
    value_format_name: percent_2
  }

  measure: net_new_conversions_current {
    group_label: "Headline Metrics"
    label: "Net New Conversions (Current Period)"
    description: "Current-period conversions where Customer Type = Net New. Also called: new customers, first-time subscribers."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Current' AND ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.order_type = 'Net New' AND {% if upff_signup_funnel.plan_frequency_filter._is_filtered %} ${TABLE}.platform <> 'Vizio TV' AND {% endif %} {% condition plan_frequency_filter %} ${TABLE}.plan_frequency {% endcondition %} THEN ${user_pk} END)
      {% if upff_signup_funnel.plan_frequency_filter._is_filtered %} + COALESCE(SUM(CASE WHEN ${TABLE}.period = 'Current' AND ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.order_type = 'Net New' AND ${TABLE}.step_number = 1 AND ${TABLE}.platform = 'Vizio TV' THEN ${vizio_plan_weight} END), 0) {% endif %} ;;
    value_format_name: decimal_0
  }

  measure: rejoin_conversions_current {
    group_label: "Headline Metrics"
    label: "Rejoin Conversions (Current Period)"
    description: "Current-period conversions where Customer Type = Rejoin. Also called: rejoins, returning customers, reactivations, win-backs."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Current' AND ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.order_type = 'Rejoin' AND {% if upff_signup_funnel.plan_frequency_filter._is_filtered %} ${TABLE}.platform <> 'Vizio TV' AND {% endif %} {% condition plan_frequency_filter %} ${TABLE}.plan_frequency {% endcondition %} THEN ${user_pk} END)
      {% if upff_signup_funnel.plan_frequency_filter._is_filtered %} + COALESCE(SUM(CASE WHEN ${TABLE}.period = 'Current' AND ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.order_type = 'Rejoin' AND ${TABLE}.step_number = 1 AND ${TABLE}.platform = 'Vizio TV' THEN ${vizio_plan_weight} END), 0) {% endif %} ;;
    value_format_name: decimal_0
  }

  measure: net_new_conversions_prior {
    group_label: "Headline Metrics"
    label: "Net New Conversions (Prior Period)"
    description: "Prior-period conversions where Customer Type = Net New. Also called: new customers, first-time subscribers."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Prior' AND ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.order_type = 'Net New' AND {% if upff_signup_funnel.plan_frequency_filter._is_filtered %} ${TABLE}.platform <> 'Vizio TV' AND {% endif %} {% condition plan_frequency_filter %} ${TABLE}.plan_frequency {% endcondition %} THEN ${user_pk} END)
      {% if upff_signup_funnel.plan_frequency_filter._is_filtered %} + COALESCE(SUM(CASE WHEN ${TABLE}.period = 'Prior' AND ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.order_type = 'Net New' AND ${TABLE}.step_number = 1 AND ${TABLE}.platform = 'Vizio TV' THEN ${vizio_plan_weight} END), 0) {% endif %} ;;
    value_format_name: decimal_0
  }

  measure: rejoin_conversions_prior {
    group_label: "Headline Metrics"
    label: "Rejoin Conversions (Prior Period)"
    description: "Prior-period conversions where Customer Type = Rejoin. Also called: rejoins, returning customers, reactivations, win-backs."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Prior' AND ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.order_type = 'Rejoin' AND {% if upff_signup_funnel.plan_frequency_filter._is_filtered %} ${TABLE}.platform <> 'Vizio TV' AND {% endif %} {% condition plan_frequency_filter %} ${TABLE}.plan_frequency {% endcondition %} THEN ${user_pk} END)
      {% if upff_signup_funnel.plan_frequency_filter._is_filtered %} + COALESCE(SUM(CASE WHEN ${TABLE}.period = 'Prior' AND ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.order_type = 'Rejoin' AND ${TABLE}.step_number = 1 AND ${TABLE}.platform = 'Vizio TV' THEN ${vizio_plan_weight} END), 0) {% endif %} ;;
    value_format_name: decimal_0
  }

  measure: conversions_pct_change {
    group_label: "Headline Metrics"
    label: "Conversions Percent Change (Current vs Prior)"
    description: "Percent change in conversions from the prior period to the current period. Also called: growth in sign-ups, change in subscriptions."
    type: number
    sql: (1.0 * ${conversions_current} - ${conversions_prior}) / NULLIF(${conversions_prior}, 0) ;;
    value_format_name: percent_2
  }

  measure: effective_conversion_change_pp {
    group_label: "Headline Metrics"
    label: "Conversion Rate Change in Percentage Points (Current vs Prior)"
    description: "Current period conversion rate minus prior period conversion rate, in percentage points (e.g. 1.5 means the rate rose by 1.5 points). Use when asked whether conversion improved or declined."
    type: number
    sql: 100.0 * (${effective_conversion_current} - ${effective_conversion_prior}) ;;
    value_format_name: decimal_2
  }

  measure: avg_daily_effective_conversion_change_pp {
    group_label: "Headline Metrics"
    label: "Average Daily Conversion Rate Change in Percentage Points"
    description: "Current minus prior average daily conversion rate, in percentage points."
    type: number
    sql: 100.0 * (${avg_daily_effective_conversion_current} - ${avg_daily_effective_conversion_prior}) ;;
    value_format_name: decimal_2
  }

  # ---------------------------------------------------------------------------
  # Trend metrics (group by Period with Entry Date or Day of Period)
  # ---------------------------------------------------------------------------

  measure: entries {
    group_label: "Trend Metrics"
    label: "Entries"
    description: "Number of users who entered the funnel (installs plus landing page visitors). Group by Period, Entry Date or Day of Period for trends."
    type: count_distinct
    sql: ${user_pk} ;;
    value_format_name: decimal_0
    drill_fields: [detail*]
  }

  measure: conversions {
    group_label: "Trend Metrics"
    label: "Conversions"
    description: "Number of users who completed an order within the attribution window. Group by Period, Entry Date or Day of Period for trends. Also called: sign-ups, subscriptions, orders."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.order_completed_at IS NOT NULL AND {% if upff_signup_funnel.plan_frequency_filter._is_filtered %} ${TABLE}.platform <> 'Vizio TV' AND {% endif %} {% condition plan_frequency_filter %} ${TABLE}.plan_frequency {% endcondition %} THEN ${user_pk} END)
      {% if upff_signup_funnel.plan_frequency_filter._is_filtered %} + COALESCE(SUM(CASE WHEN ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.step_number = 1 AND ${TABLE}.platform = 'Vizio TV' THEN ${vizio_plan_weight} END), 0) {% endif %} ;;
    value_format_name: decimal_0
    drill_fields: [detail*]
  }

  measure: effective_conversion {
    group_label: "Trend Metrics"
    label: "Conversion Rate"
    description: "Entry-to-order conversion rate (conversions / entries). Group by Period to compare Current vs Prior, or by Entry Date / Day of Period for a daily trend."
    type: number
    sql: 1.0 * ${conversions} / NULLIF(${entries}, 0) ;;
    value_format_name: percent_2
  }

  # ---------------------------------------------------------------------------
  # Trial to paid (orders before 2026-09-09)
  # ---------------------------------------------------------------------------

  measure: trial_orders_current {
    group_label: "Trial to Paid"
    label: "Free Trial Sign-Ups (Current Period)"
    description: "Current-period users whose order was a free-trial sign-up (completed before 2026-09-09). Also called: trial starts, trials."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Current' AND ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.order_completed_at < '2026-09-09' AND COALESCE(${TABLE}.order_type, '') <> 'Rejoin' AND {% if upff_signup_funnel.plan_frequency_filter._is_filtered %} ${TABLE}.platform <> 'Vizio TV' AND {% endif %} {% condition plan_frequency_filter %} ${TABLE}.plan_frequency {% endcondition %} THEN ${user_pk} END)
      {% if upff_signup_funnel.plan_frequency_filter._is_filtered %} + COALESCE(SUM(CASE WHEN ${TABLE}.period = 'Current' AND ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.order_completed_at < '2026-09-09' AND COALESCE(${TABLE}.order_type, '') <> 'Rejoin' AND ${TABLE}.step_number = 1 AND ${TABLE}.platform = 'Vizio TV' THEN ${vizio_plan_weight} END), 0) {% endif %} ;;
    value_format_name: decimal_0
  }

  measure: trial_paid_current {
    group_label: "Trial to Paid"
    label: "Trials Converted to Paid (Current Period)"
    description: "Current-period free-trial conversions. Web: user-level (Chargebee payment within 10 days of the order). Mobile and Connected TV: aggregate Vimeo OTT trial conversions received during the period dates, by platform. Also called: trial conversions."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Current' AND ${TABLE}.platform = 'Web'
                              AND ${TABLE}.order_completed_at < '2026-09-09'
                              AND COALESCE(${TABLE}.order_type, '') <> 'Rejoin'
                              AND ${TABLE}.paid_at IS NOT NULL AND {% condition plan_frequency_filter %} ${TABLE}.plan_frequency {% endcondition %} THEN ${user_pk} END)
         + {% if upff_signup_funnel.plan_frequency._is_selected %} 0 {% else %} SUM(CASE WHEN ${TABLE}.period = 'Current' AND ${TABLE}.platform <> 'Web' THEN (CASE WHEN {% condition plan_frequency_filter %} 'Monthly' {% endcondition %} THEN COALESCE(${TABLE}.vimeo_trial_monthly_s1, 0) ELSE 0 END + CASE WHEN {% condition plan_frequency_filter %} 'Yearly' {% endcondition %} THEN COALESCE(${TABLE}.vimeo_trial_yearly_s1, 0) ELSE 0 END + CASE WHEN {% condition plan_frequency_filter %} 'Unknown' {% endcondition %} THEN COALESCE(${TABLE}.vimeo_trial_unknown_s1, 0) ELSE 0 END) ELSE 0 END) {% endif %} ;;
    value_format_name: decimal_0
  }


  measure: trial_to_paid_rate_current {
    group_label: "Trial to Paid"
    label: "Trial to Paid Rate (Current Period)"
    description: "Share of current-period free-trial sign-ups who became paying customers. Also called: trial conversion rate, trial-to-paid conversion."
    type: number
    sql: 1.0 * ${trial_paid_current} / NULLIF(${trial_orders_current}, 0) ;;
    value_format_name: percent_2
  }

  measure: trial_orders_prior {
    group_label: "Trial to Paid"
    label: "Free Trial Sign-Ups (Prior Period)"
    description: "Prior-period users whose order was a free-trial sign-up (completed before 2026-09-09). Also called: trial starts, trials."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Prior' AND ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.order_completed_at < '2026-09-09' AND COALESCE(${TABLE}.order_type, '') <> 'Rejoin' AND {% if upff_signup_funnel.plan_frequency_filter._is_filtered %} ${TABLE}.platform <> 'Vizio TV' AND {% endif %} {% condition plan_frequency_filter %} ${TABLE}.plan_frequency {% endcondition %} THEN ${user_pk} END)
      {% if upff_signup_funnel.plan_frequency_filter._is_filtered %} + COALESCE(SUM(CASE WHEN ${TABLE}.period = 'Prior' AND ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.order_completed_at < '2026-09-09' AND COALESCE(${TABLE}.order_type, '') <> 'Rejoin' AND ${TABLE}.step_number = 1 AND ${TABLE}.platform = 'Vizio TV' THEN ${vizio_plan_weight} END), 0) {% endif %} ;;
    value_format_name: decimal_0
  }

  measure: trial_paid_prior {
    group_label: "Trial to Paid"
    label: "Trials Converted to Paid (Prior Period)"
    description: "Prior-period free-trial conversions. Web: user-level (Chargebee payment within 10 days of the order). Mobile and Connected TV: aggregate Vimeo OTT trial conversions received during the period dates, by platform. Also called: trial conversions."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Prior' AND ${TABLE}.platform = 'Web'
                              AND ${TABLE}.order_completed_at < '2026-09-09'
                              AND COALESCE(${TABLE}.order_type, '') <> 'Rejoin'
                              AND ${TABLE}.paid_at IS NOT NULL AND {% condition plan_frequency_filter %} ${TABLE}.plan_frequency {% endcondition %} THEN ${user_pk} END)
         + {% if upff_signup_funnel.plan_frequency._is_selected %} 0 {% else %} SUM(CASE WHEN ${TABLE}.period = 'Prior' AND ${TABLE}.platform <> 'Web' THEN (CASE WHEN {% condition plan_frequency_filter %} 'Monthly' {% endcondition %} THEN COALESCE(${TABLE}.vimeo_trial_monthly_s1, 0) ELSE 0 END + CASE WHEN {% condition plan_frequency_filter %} 'Yearly' {% endcondition %} THEN COALESCE(${TABLE}.vimeo_trial_yearly_s1, 0) ELSE 0 END + CASE WHEN {% condition plan_frequency_filter %} 'Unknown' {% endcondition %} THEN COALESCE(${TABLE}.vimeo_trial_unknown_s1, 0) ELSE 0 END) ELSE 0 END) {% endif %} ;;
    value_format_name: decimal_0
  }


  measure: trial_to_paid_rate_prior {
    group_label: "Trial to Paid"
    label: "Trial to Paid Rate (Prior Period)"
    description: "Share of prior-period free-trial sign-ups who became paying customers. Also called: trial conversion rate, trial-to-paid conversion."
    type: number
    sql: 1.0 * ${trial_paid_prior} / NULLIF(${trial_orders_prior}, 0) ;;
    value_format_name: percent_2
  }

  measure: paying_customers_current {
    group_label: "Trial to Paid"
    label: "Paying Customers (Current Period)"
    description: "Current-period paying customers: paid-only orders (on/after 2026-09-09) plus converted free trials (Web user-level; mobile and Connected TV from aggregate Vimeo OTT trial conversions received during the period). Also called: paid subscribers, paid conversions."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Current' AND ${TABLE}.paid_at IS NOT NULL AND {% if upff_signup_funnel.plan_frequency_filter._is_filtered %} ${TABLE}.platform <> 'Vizio TV' AND {% endif %} {% condition plan_frequency_filter %} ${TABLE}.plan_frequency {% endcondition %} THEN ${user_pk} END)
         + {% if upff_signup_funnel.plan_frequency._is_selected %} 0 {% else %} SUM(CASE WHEN ${TABLE}.period = 'Current' AND ${TABLE}.platform <> 'Web' THEN (CASE WHEN {% condition plan_frequency_filter %} 'Monthly' {% endcondition %} THEN COALESCE(${TABLE}.vimeo_trial_monthly_s1, 0) ELSE 0 END + CASE WHEN {% condition plan_frequency_filter %} 'Yearly' {% endcondition %} THEN COALESCE(${TABLE}.vimeo_trial_yearly_s1, 0) ELSE 0 END + CASE WHEN {% condition plan_frequency_filter %} 'Unknown' {% endcondition %} THEN COALESCE(${TABLE}.vimeo_trial_unknown_s1, 0) ELSE 0 END) ELSE 0 END) {% endif %}
         {% if upff_signup_funnel.plan_frequency_filter._is_filtered %} + COALESCE(SUM(CASE WHEN ${TABLE}.period = 'Current' AND ${TABLE}.paid_at IS NOT NULL AND ${TABLE}.step_number = 1 AND ${TABLE}.platform = 'Vizio TV' THEN ${vizio_plan_weight} END), 0) {% endif %} ;;
    value_format_name: decimal_0
  }


  measure: entry_to_paid_rate_current {
    group_label: "Trial to Paid"
    label: "Entry to Paid Rate (Current Period)"
    description: "Paying Customers / Entries for the current period. The fair way to compare the free-trial period with the paid-only test, since both end in a paying customer. Also called: paid conversion rate, visit-to-paid, install-to-paid."
    type: number
    sql: 1.0 * ${paying_customers_current} / NULLIF(${entries_current}, 0) ;;
    value_format_name: percent_2
  }

  measure: paying_customers_prior {
    group_label: "Trial to Paid"
    label: "Paying Customers (Prior Period)"
    description: "Prior-period paying customers: paid-only orders (on/after 2026-09-09) plus converted free trials (Web user-level; mobile and Connected TV from aggregate Vimeo OTT trial conversions received during the period). Also called: paid subscribers, paid conversions."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Prior' AND ${TABLE}.paid_at IS NOT NULL AND {% if upff_signup_funnel.plan_frequency_filter._is_filtered %} ${TABLE}.platform <> 'Vizio TV' AND {% endif %} {% condition plan_frequency_filter %} ${TABLE}.plan_frequency {% endcondition %} THEN ${user_pk} END)
         + {% if upff_signup_funnel.plan_frequency._is_selected %} 0 {% else %} SUM(CASE WHEN ${TABLE}.period = 'Prior' AND ${TABLE}.platform <> 'Web' THEN (CASE WHEN {% condition plan_frequency_filter %} 'Monthly' {% endcondition %} THEN COALESCE(${TABLE}.vimeo_trial_monthly_s1, 0) ELSE 0 END + CASE WHEN {% condition plan_frequency_filter %} 'Yearly' {% endcondition %} THEN COALESCE(${TABLE}.vimeo_trial_yearly_s1, 0) ELSE 0 END + CASE WHEN {% condition plan_frequency_filter %} 'Unknown' {% endcondition %} THEN COALESCE(${TABLE}.vimeo_trial_unknown_s1, 0) ELSE 0 END) ELSE 0 END) {% endif %}
         {% if upff_signup_funnel.plan_frequency_filter._is_filtered %} + COALESCE(SUM(CASE WHEN ${TABLE}.period = 'Prior' AND ${TABLE}.paid_at IS NOT NULL AND ${TABLE}.step_number = 1 AND ${TABLE}.platform = 'Vizio TV' THEN ${vizio_plan_weight} END), 0) {% endif %} ;;
    value_format_name: decimal_0
  }


  measure: entry_to_paid_rate_prior {
    group_label: "Trial to Paid"
    label: "Entry to Paid Rate (Prior Period)"
    description: "Paying Customers / Entries for the prior period. The fair way to compare the free-trial period with the paid-only test, since both end in a paying customer. Also called: paid conversion rate, visit-to-paid, install-to-paid."
    type: number
    sql: 1.0 * ${paying_customers_prior} / NULLIF(${entries_prior}, 0) ;;
    value_format_name: percent_2
  }

  measure: entry_to_paid_rate_change_pp {
    group_label: "Trial to Paid"
    label: "Entry to Paid Rate Change in Percentage Points"
    description: "Current minus prior Entry to Paid Rate, in percentage points. Set Prior to a week before 2026-09-09 and Current to a week after to compare the free trial with the paid-only test."
    type: number
    sql: 100.0 * (${entry_to_paid_rate_current} - ${entry_to_paid_rate_prior}) ;;
    value_format_name: decimal_2
  }

  measure: paying_customers {
    group_label: "Trial to Paid"
    label: "Paying Customers"
    description: "Paid-only orders plus converted free trials (Web user-level; mobile and Connected TV from aggregate Vimeo OTT trial conversions), for any grouping such as Platform or Period."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.paid_at IS NOT NULL AND {% if upff_signup_funnel.plan_frequency_filter._is_filtered %} ${TABLE}.platform <> 'Vizio TV' AND {% endif %} {% condition plan_frequency_filter %} ${TABLE}.plan_frequency {% endcondition %} THEN ${user_pk} END)
         + {% if upff_signup_funnel.plan_frequency._is_selected %} 0 {% else %} SUM(CASE WHEN ${TABLE}.platform <> 'Web' THEN (CASE WHEN {% condition plan_frequency_filter %} 'Monthly' {% endcondition %} THEN COALESCE(${TABLE}.vimeo_trial_monthly_s1, 0) ELSE 0 END + CASE WHEN {% condition plan_frequency_filter %} 'Yearly' {% endcondition %} THEN COALESCE(${TABLE}.vimeo_trial_yearly_s1, 0) ELSE 0 END + CASE WHEN {% condition plan_frequency_filter %} 'Unknown' {% endcondition %} THEN COALESCE(${TABLE}.vimeo_trial_unknown_s1, 0) ELSE 0 END) ELSE 0 END) {% endif %}
         {% if upff_signup_funnel.plan_frequency_filter._is_filtered %} + COALESCE(SUM(CASE WHEN ${TABLE}.paid_at IS NOT NULL AND ${TABLE}.step_number = 1 AND ${TABLE}.platform = 'Vizio TV' THEN ${vizio_plan_weight} END), 0) {% endif %} ;;
    value_format_name: decimal_0
  }


  measure: entry_to_paid_rate {
    group_label: "Trial to Paid"
    label: "Entry to Paid Rate"
    description: "Paying Customers / Entries, for any grouping. Group by Entry Week across 2026-09-09 to see the free trial vs the paid-only test."
    type: number
    sql: 1.0 * ${paying_customers} / NULLIF(${entries}, 0) ;;
    value_format_name: percent_2
  }

  measure: vimeo_trial_conversions_current {
    group_label: "Trial to Paid"
    label: "Vimeo Trial Conversions (Current Period)"
    description: "Count of Vimeo OTT free-trial-converted events received during the current period dates, by platform (ios+tvos as iOS, android+android_tv as Android, amazon_fire_tv+amazon_fire_tablet as Amazon Fire TV, plus Roku, Vizio TV and Web). Aggregate, not tied to individual funnel users."
    type: number
    sql: SUM(CASE WHEN ${TABLE}.period = 'Current' THEN (CASE WHEN {% condition plan_frequency_filter %} 'Monthly' {% endcondition %} THEN COALESCE(${TABLE}.vimeo_trial_monthly_s1, 0) ELSE 0 END + CASE WHEN {% condition plan_frequency_filter %} 'Yearly' {% endcondition %} THEN COALESCE(${TABLE}.vimeo_trial_yearly_s1, 0) ELSE 0 END + CASE WHEN {% condition plan_frequency_filter %} 'Unknown' {% endcondition %} THEN COALESCE(${TABLE}.vimeo_trial_unknown_s1, 0) ELSE 0 END) ELSE 0 END) ;;
    value_format_name: decimal_0
  }

  measure: vimeo_trial_conversions_prior {
    group_label: "Trial to Paid"
    label: "Vimeo Trial Conversions (Prior Period)"
    description: "Count of Vimeo OTT free-trial-converted events received during the prior period dates, by platform (ios+tvos as iOS, android+android_tv as Android, amazon_fire_tv+amazon_fire_tablet as Amazon Fire TV, plus Roku, Vizio TV and Web). Aggregate, not tied to individual funnel users."
    type: number
    sql: SUM(CASE WHEN ${TABLE}.period = 'Prior' THEN (CASE WHEN {% condition plan_frequency_filter %} 'Monthly' {% endcondition %} THEN COALESCE(${TABLE}.vimeo_trial_monthly_s1, 0) ELSE 0 END + CASE WHEN {% condition plan_frequency_filter %} 'Yearly' {% endcondition %} THEN COALESCE(${TABLE}.vimeo_trial_yearly_s1, 0) ELSE 0 END + CASE WHEN {% condition plan_frequency_filter %} 'Unknown' {% endcondition %} THEN COALESCE(${TABLE}.vimeo_trial_unknown_s1, 0) ELSE 0 END) ELSE 0 END) ;;
    value_format_name: decimal_0
  }

  measure: trial_to_paid_rate_change_pp {
    group_label: "Trial to Paid"
    label: "Trial to Paid Rate Change in Percentage Points"
    description: "Current minus prior Trial to Paid Rate, in percentage points."
    type: number
    sql: 100.0 * (${trial_to_paid_rate_current} - ${trial_to_paid_rate_prior}) ;;
    value_format_name: decimal_2
  }

  measure: trial_orders {
    group_label: "Trial to Paid"
    label: "Free Trial Sign-Ups"
    description: "Users whose order was a free-trial sign-up (before 2026-09-09), for any grouping such as Platform or Entry Week."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.order_completed_at < '2026-09-09' AND COALESCE(${TABLE}.order_type, '') <> 'Rejoin' AND {% if upff_signup_funnel.plan_frequency_filter._is_filtered %} ${TABLE}.platform <> 'Vizio TV' AND {% endif %} {% condition plan_frequency_filter %} ${TABLE}.plan_frequency {% endcondition %} THEN ${user_pk} END)
      {% if upff_signup_funnel.plan_frequency_filter._is_filtered %} + COALESCE(SUM(CASE WHEN ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.order_completed_at < '2026-09-09' AND COALESCE(${TABLE}.order_type, '') <> 'Rejoin' AND ${TABLE}.step_number = 1 AND ${TABLE}.platform = 'Vizio TV' THEN ${vizio_plan_weight} END), 0) {% endif %} ;;
    value_format_name: decimal_0
  }

  measure: trial_paid {
    group_label: "Trial to Paid"
    label: "Trials Converted to Paid"
    description: "Free-trial conversions for any grouping. Web: user-level. Mobile and Connected TV: aggregate Vimeo OTT trial conversions received during the period dates."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.platform = 'Web' AND ${TABLE}.order_completed_at < '2026-09-09'
                              AND COALESCE(${TABLE}.order_type, '') <> 'Rejoin'
                              AND ${TABLE}.paid_at IS NOT NULL AND {% condition plan_frequency_filter %} ${TABLE}.plan_frequency {% endcondition %} THEN ${user_pk} END)
         + {% if upff_signup_funnel.plan_frequency._is_selected %} 0 {% else %} SUM(CASE WHEN ${TABLE}.platform <> 'Web' THEN (CASE WHEN {% condition plan_frequency_filter %} 'Monthly' {% endcondition %} THEN COALESCE(${TABLE}.vimeo_trial_monthly_s1, 0) ELSE 0 END + CASE WHEN {% condition plan_frequency_filter %} 'Yearly' {% endcondition %} THEN COALESCE(${TABLE}.vimeo_trial_yearly_s1, 0) ELSE 0 END + CASE WHEN {% condition plan_frequency_filter %} 'Unknown' {% endcondition %} THEN COALESCE(${TABLE}.vimeo_trial_unknown_s1, 0) ELSE 0 END) ELSE 0 END) {% endif %} ;;
    value_format_name: decimal_0
  }


  measure: trial_to_paid_rate {
    group_label: "Trial to Paid"
    label: "Trial to Paid Rate"
    description: "Trials Converted to Paid / Free Trial Sign-Ups, for any grouping (e.g. by Platform or Entry Week)."
    type: number
    sql: 1.0 * ${trial_paid} / NULLIF(${trial_orders}, 0) ;;
    value_format_name: percent_2
  }

  measure: avg_days_order_to_paid {
    group_label: "Trial to Paid"
    label: "Average Days from Trial Start to Paid"
    description: "Average days between a free-trial order and becoming a paying customer."
    type: average
    sql: CASE WHEN ${TABLE}.step_number = 1 AND ${TABLE}.order_completed_at < '2026-09-09' AND COALESCE(${TABLE}.order_type, '') <> 'Rejoin' THEN ${days_order_to_paid} END ;;
    value_format_name: decimal_1
  }

  # ---------------------------------------------------------------------------
  # Plan frequency columns (Monthly vs Yearly side by side, any grouping)
  # ---------------------------------------------------------------------------

  measure: monthly_conversions_current {
    group_label: "Plan Frequency"
    label: "Monthly Conversions (Current Period)"
    description: "Current-period conversions on the monthly plan. Use as a column next to Platform, Customer Type or other fields to show monthly and yearly side by side. Also called: monthly sign-ups, monthly subscribers, month-to-month orders. Vizio TV records no plan, so its orders are split using the other platforms' monthly/yearly mix in the same period (an estimate). Ignores Plan Frequency Filter, since the plan is already part of the measure."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Current' AND ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.platform <> 'Vizio TV' AND ${TABLE}.plan_frequency = 'Monthly' THEN ${user_pk} END)
      + COALESCE(SUM(CASE WHEN ${TABLE}.period = 'Current' AND ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.step_number = 1 AND ${TABLE}.platform = 'Vizio TV' THEN ${TABLE}.est_monthly_share END), 0) ;;
    value_format_name: decimal_0
  }

  measure: monthly_conversion_rate_current {
    group_label: "Plan Frequency"
    label: "Monthly Conversion Rate (Current Period)"
    description: "Current-period monthly-plan conversions divided by all current-period entries."
    type: number
    sql: 1.0 * ${monthly_conversions_current} / NULLIF(${entries_current}, 0) ;;
    value_format_name: percent_2
  }

  measure: yearly_conversions_current {
    group_label: "Plan Frequency"
    label: "Yearly Conversions (Current Period)"
    description: "Current-period conversions on the yearly plan. Use as a column next to Platform, Customer Type or other fields to show monthly and yearly side by side. Also called: yearly sign-ups, yearly subscribers, annual orders. Vizio TV records no plan, so its orders are split using the other platforms' monthly/yearly mix in the same period (an estimate). Ignores Plan Frequency Filter, since the plan is already part of the measure."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Current' AND ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.platform <> 'Vizio TV' AND ${TABLE}.plan_frequency = 'Yearly' THEN ${user_pk} END)
      + COALESCE(SUM(CASE WHEN ${TABLE}.period = 'Current' AND ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.step_number = 1 AND ${TABLE}.platform = 'Vizio TV' THEN (1 - ${TABLE}.est_monthly_share) END), 0) ;;
    value_format_name: decimal_0
  }

  measure: yearly_conversion_rate_current {
    group_label: "Plan Frequency"
    label: "Yearly Conversion Rate (Current Period)"
    description: "Current-period yearly-plan conversions divided by all current-period entries."
    type: number
    sql: 1.0 * ${yearly_conversions_current} / NULLIF(${entries_current}, 0) ;;
    value_format_name: percent_2
  }

  measure: yearly_share_current {
    group_label: "Plan Frequency"
    label: "Yearly Share of Conversions (Current Period)"
    description: "Share of current-period conversions with a known plan that chose Yearly (Yearly / (Monthly + Yearly)). Monthly share = 100% minus this. Also called: annual mix, plan mix."
    type: number
    sql: 1.0 * ${yearly_conversions_current} / NULLIF(${monthly_conversions_current} + ${yearly_conversions_current}, 0) ;;
    value_format_name: percent_2
  }

  measure: monthly_conversions_prior {
    group_label: "Plan Frequency"
    label: "Monthly Conversions (Prior Period)"
    description: "Prior-period conversions on the monthly plan. Use as a column next to Platform, Customer Type or other fields to show monthly and yearly side by side. Also called: monthly sign-ups, monthly subscribers, month-to-month orders. Vizio TV records no plan, so its orders are split using the other platforms' monthly/yearly mix in the same period (an estimate). Ignores Plan Frequency Filter, since the plan is already part of the measure."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Prior' AND ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.platform <> 'Vizio TV' AND ${TABLE}.plan_frequency = 'Monthly' THEN ${user_pk} END)
      + COALESCE(SUM(CASE WHEN ${TABLE}.period = 'Prior' AND ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.step_number = 1 AND ${TABLE}.platform = 'Vizio TV' THEN ${TABLE}.est_monthly_share END), 0) ;;
    value_format_name: decimal_0
  }

  measure: monthly_conversion_rate_prior {
    group_label: "Plan Frequency"
    label: "Monthly Conversion Rate (Prior Period)"
    description: "Prior-period monthly-plan conversions divided by all prior-period entries."
    type: number
    sql: 1.0 * ${monthly_conversions_prior} / NULLIF(${entries_prior}, 0) ;;
    value_format_name: percent_2
  }

  measure: yearly_conversions_prior {
    group_label: "Plan Frequency"
    label: "Yearly Conversions (Prior Period)"
    description: "Prior-period conversions on the yearly plan. Use as a column next to Platform, Customer Type or other fields to show monthly and yearly side by side. Also called: yearly sign-ups, yearly subscribers, annual orders. Vizio TV records no plan, so its orders are split using the other platforms' monthly/yearly mix in the same period (an estimate). Ignores Plan Frequency Filter, since the plan is already part of the measure."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Prior' AND ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.platform <> 'Vizio TV' AND ${TABLE}.plan_frequency = 'Yearly' THEN ${user_pk} END)
      + COALESCE(SUM(CASE WHEN ${TABLE}.period = 'Prior' AND ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.step_number = 1 AND ${TABLE}.platform = 'Vizio TV' THEN (1 - ${TABLE}.est_monthly_share) END), 0) ;;
    value_format_name: decimal_0
  }

  measure: yearly_conversion_rate_prior {
    group_label: "Plan Frequency"
    label: "Yearly Conversion Rate (Prior Period)"
    description: "Prior-period yearly-plan conversions divided by all prior-period entries."
    type: number
    sql: 1.0 * ${yearly_conversions_prior} / NULLIF(${entries_prior}, 0) ;;
    value_format_name: percent_2
  }

  measure: yearly_share_prior {
    group_label: "Plan Frequency"
    label: "Yearly Share of Conversions (Prior Period)"
    description: "Share of prior-period conversions with a known plan that chose Yearly (Yearly / (Monthly + Yearly)). Monthly share = 100% minus this. Also called: annual mix, plan mix."
    type: number
    sql: 1.0 * ${yearly_conversions_prior} / NULLIF(${monthly_conversions_prior} + ${yearly_conversions_prior}, 0) ;;
    value_format_name: percent_2
  }

  measure: yearly_share_change_pp {
    group_label: "Plan Frequency"
    label: "Yearly Share of Conversions Change in Percentage Points"
    description: "Current minus prior Yearly Share of Conversions, in percentage points. Positive means the mix shifted toward yearly plans (e.g. after the 2026-12-08 price change)."
    type: number
    sql: 100.0 * (${yearly_share_current} - ${yearly_share_prior}) ;;
    value_format_name: decimal_2
  }

  measure: monthly_conversions {
    group_label: "Plan Frequency"
    label: "Monthly Conversions"
    description: "Conversions on the monthly plan for any grouping, e.g. Entry Date or Day of Period with Period pivoted. Vizio TV records no plan, so its orders are split using the other platforms' monthly/yearly mix in the same period (an estimate). Ignores Plan Frequency Filter, since the plan is already part of the measure."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.platform <> 'Vizio TV' AND ${TABLE}.plan_frequency = 'Monthly' THEN ${user_pk} END)
      + COALESCE(SUM(CASE WHEN ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.step_number = 1 AND ${TABLE}.platform = 'Vizio TV' THEN ${TABLE}.est_monthly_share END), 0) ;;
    value_format_name: decimal_0
  }

  measure: yearly_conversions {
    group_label: "Plan Frequency"
    label: "Yearly Conversions"
    description: "Conversions on the yearly plan for any grouping, e.g. Entry Date or Day of Period with Period pivoted. Vizio TV records no plan, so its orders are split using the other platforms' monthly/yearly mix in the same period (an estimate). Ignores Plan Frequency Filter, since the plan is already part of the measure."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.platform <> 'Vizio TV' AND ${TABLE}.plan_frequency = 'Yearly' THEN ${user_pk} END)
      + COALESCE(SUM(CASE WHEN ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.step_number = 1 AND ${TABLE}.platform = 'Vizio TV' THEN (1 - ${TABLE}.est_monthly_share) END), 0) ;;
    value_format_name: decimal_0
  }

  measure: unknown_plan_conversions {
    group_label: "Plan Frequency"
    label: "Unknown Plan Conversions"
    description: "Conversions with no recorded plan, excluding Vizio TV (which is split into Monthly and Yearly by estimate). Mostly web rejoins."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.order_completed_at IS NOT NULL AND ${TABLE}.platform <> 'Vizio TV' AND ${TABLE}.plan_frequency = 'Unknown' THEN ${user_pk} END) ;;
    value_format_name: decimal_0
  }

  # ---------------------------------------------------------------------------
  # Platform comparison (respects the period filters)
  # ---------------------------------------------------------------------------

  measure: effective_conversion_ios {
    group_label: "Platform Comparison"
    label: "Conversion Rate - iOS"
    description: "Entry-to-order conversion rate for the iOS app only."
    type: number
    sql: 1.0 * COUNT(DISTINCT CASE WHEN ${platform} = 'iOS' AND ${TABLE}.order_completed_at IS NOT NULL THEN ${user_pk} END)
      / NULLIF(COUNT(DISTINCT CASE WHEN ${platform} = 'iOS' THEN ${user_pk} END), 0) ;;
    value_format_name: percent_2
  }

  measure: effective_conversion_android {
    group_label: "Platform Comparison"
    label: "Conversion Rate - Android"
    description: "Entry-to-order conversion rate for the Android app only."
    type: number
    sql: 1.0 * COUNT(DISTINCT CASE WHEN ${platform} = 'Android' AND ${TABLE}.order_completed_at IS NOT NULL THEN ${user_pk} END)
      / NULLIF(COUNT(DISTINCT CASE WHEN ${platform} = 'Android' THEN ${user_pk} END), 0) ;;
    value_format_name: percent_2
  }
  measure: effective_conversion_roku {
    group_label: "Platform Comparison"
    label: "Conversion Rate - Roku"
    description: "Entry-to-order conversion rate for the Roku app only."
    type: number
    sql: 1.0 * COUNT(DISTINCT CASE WHEN ${platform} = 'Roku' AND ${TABLE}.order_completed_at IS NOT NULL THEN ${user_pk} END)
      / NULLIF(COUNT(DISTINCT CASE WHEN ${platform} = 'Roku' THEN ${user_pk} END), 0) ;;
    value_format_name: percent_2
  }

  measure: effective_conversion_fire_tv {
    group_label: "Platform Comparison"
    label: "Conversion Rate - Amazon Fire TV"
    description: "Entry-to-order conversion rate for the Amazon Fire TV app only."
    type: number
    sql: 1.0 * COUNT(DISTINCT CASE WHEN ${platform} = 'Amazon Fire TV' AND ${TABLE}.order_completed_at IS NOT NULL THEN ${user_pk} END)
      / NULLIF(COUNT(DISTINCT CASE WHEN ${platform} = 'Amazon Fire TV' THEN ${user_pk} END), 0) ;;
    value_format_name: percent_2
  }

  measure: effective_conversion_vizio {
    group_label: "Platform Comparison"
    label: "Conversion Rate - Vizio TV"
    description: "Entry-to-order conversion rate for the Vizio TV app only."
    type: number
    sql: 1.0 * COUNT(DISTINCT CASE WHEN ${platform} = 'Vizio TV' AND ${TABLE}.order_completed_at IS NOT NULL THEN ${user_pk} END)
      / NULLIF(COUNT(DISTINCT CASE WHEN ${platform} = 'Vizio TV' THEN ${user_pk} END), 0) ;;
    value_format_name: percent_2
  }

  measure: effective_conversion_ctv {
    group_label: "Platform Comparison"
    label: "Conversion Rate - Connected TV"
    description: "Entry-to-order conversion rate for all Connected TV apps combined (Roku, Amazon Fire TV, Vizio TV). Also called: CTV conversion, TV app conversion."
    type: number
    sql: 1.0 * COUNT(DISTINCT CASE WHEN ${platform_group} = 'Connected TV' AND ${TABLE}.order_completed_at IS NOT NULL THEN ${user_pk} END)
      / NULLIF(COUNT(DISTINCT CASE WHEN ${platform_group} = 'Connected TV' THEN ${user_pk} END), 0) ;;
    value_format_name: percent_2
  }


  measure: effective_conversion_web {
    group_label: "Platform Comparison"
    label: "Conversion Rate - Web"
    description: "Marketing-site landing page visit to order conversion rate for Web only."
    type: number
    sql: 1.0 * COUNT(DISTINCT CASE WHEN ${platform} = 'Web' AND ${TABLE}.order_completed_at IS NOT NULL THEN ${user_pk} END)
      / NULLIF(COUNT(DISTINCT CASE WHEN ${platform} = 'Web' THEN ${user_pk} END), 0) ;;
    value_format_name: percent_2
  }

  measure: web_share_of_conversions {
    group_label: "Platform Comparison"
    label: "Web Share of Conversions"
    description: "Percent of all conversions that came from Web (vs mobile and Connected TV apps)."
    type: number
    sql: 1.0 * COUNT(DISTINCT CASE WHEN ${platform} = 'Web' AND ${TABLE}.order_completed_at IS NOT NULL THEN ${user_pk} END)
      / NULLIF(COUNT(DISTINCT CASE WHEN ${TABLE}.order_completed_at IS NOT NULL THEN ${user_pk} END), 0) ;;
    value_format_name: percent_1
  }

  # ---------------------------------------------------------------------------
  # Funnel step metrics - Prior period (require Funnel Step)
  # ---------------------------------------------------------------------------

  measure: users_prior {
    group_label: "Funnel Step Metrics - Prior"
    label: "Users at Step (Prior Period)"
    description: "Number of prior-period users who reached each funnel step. Use with Funnel Step. Also called: step volume, users per stage."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Prior' AND ${reached_flag} = 1
                              AND (${TABLE}.step_number < 4 OR ({% if upff_signup_funnel.plan_frequency_filter._is_filtered %} ${TABLE}.platform <> 'Vizio TV' AND {% endif %} {% condition plan_frequency_filter %} ${TABLE}.plan_frequency {% endcondition %})) THEN ${user_pk} END)
         {% if upff_signup_funnel.plan_frequency_filter._is_filtered %} + COALESCE(SUM(CASE WHEN ${TABLE}.period = 'Prior' AND ${reached_flag} = 1 AND ${TABLE}.step_number >= 4 AND ${TABLE}.platform = 'Vizio TV' THEN ${vizio_plan_weight} END), 0) {% endif %} ;;
    value_format_name: decimal_0
    required_fields: [step_name]
  }

  measure: prev_users_prior {
    hidden: yes
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Prior' AND ${prev_flag} = 1 THEN ${user_pk} END) ;;
  }

  measure: step_entries_prior {
    hidden: yes
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Prior' THEN ${user_pk} END) ;;
  }

  measure: pct_of_entries_prior {
    group_label: "Funnel Step Metrics - Prior"
    label: "Percent of Entries Reaching Step (Prior Period)"
    description: "Share of all prior-period entries that reached each step (effective, cumulative conversion from the top of the funnel). On the OVERALL row this equals the entry-to-order conversion rate. Use with Funnel Step."
    type: number
    sql: 1.0 * ${users_prior} / NULLIF(${step_entries_prior}, 0) ;;
    value_format_name: percent_2
    required_fields: [step_name]
  }

  measure: step_conversion_prior {
    group_label: "Funnel Step Metrics - Prior"
    label: "Step Conversion Rate (Prior Period)"
    description: "Share of users at the previous step who reached this step, for steps 2-4 (prior period). Use to find where users drop off. Also called: step-to-step conversion, drop-off rate (100% minus this). Use with Funnel Step."
    type: number
    sql: CASE WHEN MAX(${step_number}) BETWEEN 2 AND 4
      THEN 1.0 * ${users_prior} / NULLIF(${prev_users_prior}, 0) END ;;
    value_format_name: percent_2
    required_fields: [step_name]
  }

  measure: avg_daily_step_conversion_prior {
    group_label: "Funnel Step Metrics - Prior"
    label: "Average Daily Step Conversion Rate (Prior Period)"
    description: "Step conversion rate from the previous step, averaged across each day of the prior period (steps 2-4). Use with Funnel Step."
    type: number
    sql:
      CASE WHEN MAX(${step_number}) BETWEEN 2 AND 4 THEN
        SUM(CASE WHEN ${TABLE}.period = 'Prior' AND ${reached_flag} = 1
                 THEN 1.0 / NULLIF(${day_prev_count}, 0) ELSE 0 END)
        / NULLIF(COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Prior' AND ${prev_flag} = 1 THEN ${day_key} END), 0)
      END ;;
    value_format_name: percent_2
    required_fields: [step_name]
  }

  measure: avg_daily_effective_conversion_step_prior {
    group_label: "Funnel Step Metrics - Prior"
    label: "Average Daily Percent of Entries Reaching Step (Prior Period)"
    description: "Share of entries reaching each step, averaged across each day of the prior period. On the OVERALL row this is the average daily entry-to-order conversion rate. Use with Funnel Step."
    type: number
    sql:
      SUM(CASE WHEN ${TABLE}.period = 'Prior' AND ${reached_flag} = 1
               THEN 1.0 / ${day_entries} ELSE 0 END)
      / NULLIF(COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Prior' THEN ${day_key} END), 0) ;;
    value_format_name: percent_2
    required_fields: [step_name]
  }

  measure: avg_hrs_from_prev_step_prior {
    group_label: "Funnel Step Metrics - Prior"
    label: "Average Hours from Previous Step (Prior Period)"
    description: "Average hours users took to reach each step from the previous step (prior period). On the OVERALL row, average hours from entry to order. Also called: time to convert, time between steps. Use with Funnel Step."
    type: number
    sql: AVG(CASE WHEN ${TABLE}.period = 'Prior' AND ${reached_flag} = 1 THEN ${hours_from_prev} END) ;;
    value_format_name: decimal_2
    required_fields: [step_name]
  }

  # ---------------------------------------------------------------------------
  # Funnel step metrics - Current period (require Funnel Step)
  # ---------------------------------------------------------------------------

  measure: users_current {
    group_label: "Funnel Step Metrics - Current"
    label: "Users at Step (Current Period)"
    description: "Number of current-period users who reached each funnel step. Use with Funnel Step. Also called: step volume, users per stage."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Current' AND ${reached_flag} = 1
                              AND (${TABLE}.step_number < 4 OR ({% if upff_signup_funnel.plan_frequency_filter._is_filtered %} ${TABLE}.platform <> 'Vizio TV' AND {% endif %} {% condition plan_frequency_filter %} ${TABLE}.plan_frequency {% endcondition %})) THEN ${user_pk} END)
         {% if upff_signup_funnel.plan_frequency_filter._is_filtered %} + COALESCE(SUM(CASE WHEN ${TABLE}.period = 'Current' AND ${reached_flag} = 1 AND ${TABLE}.step_number >= 4 AND ${TABLE}.platform = 'Vizio TV' THEN ${vizio_plan_weight} END), 0) {% endif %} ;;
    value_format_name: decimal_0
    required_fields: [step_name]
  }

  measure: prev_users_current {
    hidden: yes
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Current' AND ${prev_flag} = 1 THEN ${user_pk} END) ;;
  }

  measure: step_entries_current {
    hidden: yes
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Current' THEN ${user_pk} END) ;;
  }

  measure: pct_of_entries_current {
    group_label: "Funnel Step Metrics - Current"
    label: "Percent of Entries Reaching Step (Current Period)"
    description: "Share of all current-period entries that reached each step (effective, cumulative conversion from the top of the funnel). On the OVERALL row this equals the entry-to-order conversion rate. Use with Funnel Step."
    type: number
    sql: 1.0 * ${users_current} / NULLIF(${step_entries_current}, 0) ;;
    value_format_name: percent_2
    required_fields: [step_name]
  }

  measure: step_conversion_current {
    group_label: "Funnel Step Metrics - Current"
    label: "Step Conversion Rate (Current Period)"
    description: "Share of users at the previous step who reached this step, for steps 2-4 (current period). Use to find where users drop off. Also called: step-to-step conversion, drop-off rate (100% minus this). Use with Funnel Step."
    type: number
    sql: CASE WHEN MAX(${step_number}) BETWEEN 2 AND 4
      THEN 1.0 * ${users_current} / NULLIF(${prev_users_current}, 0) END ;;
    value_format_name: percent_2
    required_fields: [step_name]
  }

  measure: avg_daily_step_conversion_current {
    group_label: "Funnel Step Metrics - Current"
    label: "Average Daily Step Conversion Rate (Current Period)"
    description: "Step conversion rate from the previous step, averaged across each day of the current period (steps 2-4). Use with Funnel Step."
    type: number
    sql:
      CASE WHEN MAX(${step_number}) BETWEEN 2 AND 4 THEN
        SUM(CASE WHEN ${TABLE}.period = 'Current' AND ${reached_flag} = 1
                 THEN 1.0 / NULLIF(${day_prev_count}, 0) ELSE 0 END)
        / NULLIF(COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Current' AND ${prev_flag} = 1 THEN ${day_key} END), 0)
      END ;;
    value_format_name: percent_2
    required_fields: [step_name]
  }

  measure: avg_daily_effective_conversion_step_current {
    group_label: "Funnel Step Metrics - Current"
    label: "Average Daily Percent of Entries Reaching Step (Current Period)"
    description: "Share of entries reaching each step, averaged across each day of the current period. On the OVERALL row this is the average daily entry-to-order conversion rate. Use with Funnel Step."
    type: number
    sql:
      SUM(CASE WHEN ${TABLE}.period = 'Current' AND ${reached_flag} = 1
               THEN 1.0 / ${day_entries} ELSE 0 END)
      / NULLIF(COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Current' THEN ${day_key} END), 0) ;;
    value_format_name: percent_2
    required_fields: [step_name]
  }

  measure: avg_hrs_from_prev_step_current {
    group_label: "Funnel Step Metrics - Current"
    label: "Average Hours from Previous Step (Current Period)"
    description: "Average hours users took to reach each step from the previous step (current period). On the OVERALL row, average hours from entry to order. Also called: time to convert, time between steps. Use with Funnel Step."
    type: number
    sql: AVG(CASE WHEN ${TABLE}.period = 'Current' AND ${reached_flag} = 1 THEN ${hours_from_prev} END) ;;
    value_format_name: decimal_2
    required_fields: [step_name]
  }

  # ---------------------------------------------------------------------------
  # Funnel step metrics - change, Current vs Prior (require Funnel Step)
  # ---------------------------------------------------------------------------

  measure: users_pct_change {
    group_label: "Funnel Step Metrics - Change"
    label: "Users at Step Percent Change"
    description: "Percent change in users reaching each step, current vs prior period. Use with Funnel Step."
    type: number
    sql: (1.0 * ${users_current} - ${users_prior}) / NULLIF(${users_prior}, 0) ;;
    value_format_name: percent_2
    required_fields: [step_name]
  }

  measure: pct_of_entries_change_pp {
    group_label: "Funnel Step Metrics - Change"
    label: "Percent of Entries Reaching Step Change in Percentage Points"
    description: "Current minus prior share of entries reaching each step, in percentage points. On the OVERALL row, the change in entry-to-order conversion rate. Use with Funnel Step."
    type: number
    sql: 100.0 * (${pct_of_entries_current} - ${pct_of_entries_prior}) ;;
    value_format_name: decimal_2
    required_fields: [step_name]
  }

  measure: step_conversion_change_pp {
    group_label: "Funnel Step Metrics - Change"
    label: "Step Conversion Rate Change in Percentage Points"
    description: "Current minus prior step conversion rate, in percentage points. Use to find which step improved or declined most. Use with Funnel Step."
    type: number
    sql: 100.0 * (${step_conversion_current} - ${step_conversion_prior}) ;;
    value_format_name: decimal_2
    required_fields: [step_name]
  }

  measure: avg_daily_step_conversion_change_pp {
    group_label: "Funnel Step Metrics - Change"
    label: "Average Daily Step Conversion Rate Change in Percentage Points"
    description: "Current minus prior average daily step conversion rate, in percentage points. Use with Funnel Step."
    type: number
    sql: 100.0 * (${avg_daily_step_conversion_current} - ${avg_daily_step_conversion_prior}) ;;
    value_format_name: decimal_2
    required_fields: [step_name]
  }

  measure: avg_daily_effective_conversion_step_change_pp {
    group_label: "Funnel Step Metrics - Change"
    label: "Average Daily Percent of Entries Reaching Step Change in Percentage Points"
    description: "Current minus prior average daily share of entries reaching each step, in percentage points. Use with Funnel Step."
    type: number
    sql: 100.0 * (${avg_daily_effective_conversion_step_current} - ${avg_daily_effective_conversion_step_prior}) ;;
    value_format_name: decimal_2
    required_fields: [step_name]
  }

  # ---------------------------------------------------------------------------
  # Landing page share (Web) - pick pages with Landing Page Filter
  # ---------------------------------------------------------------------------

  measure: landing_page_visitors_current {
    group_label: "Landing Pages (Web)"
    label: "Landing Page Visitors (Current Period)"
    description: "Current-period web visitors whose landing page is one of the pages chosen in Landing Page Filter."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Current' AND ${TABLE}.platform = 'Web' AND {% condition landing_page_filter %} ${TABLE}.landing_path {% endcondition %} THEN ${user_pk} END) ;;
    value_format_name: decimal_0
  }

  measure: web_visitors_current {
    group_label: "Landing Pages (Web)"
    label: "Web Visitors (Current Period)"
    description: "All current-period web visitors (web entries). Denominator for Landing Page Share."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Current' AND ${TABLE}.platform = 'Web' THEN ${user_pk} END) ;;
    value_format_name: decimal_0
  }

  measure: landing_page_share_current {
    group_label: "Landing Pages (Web)"
    label: "Landing Page Share (Current Period)"
    description: "Percent of current-period web visitors who landed on the pages chosen in Landing Page Filter, versus the rest of the website. Group by Traffic Type or Marketing Platform to see the share within paid, organic or direct traffic. Also called: landing page traffic share, entry page share."
    type: number
    sql: 1.0 * ${landing_page_visitors_current} / NULLIF(${web_visitors_current}, 0) ;;
    value_format_name: percent_2
  }

  measure: rest_of_site_share_current {
    group_label: "Landing Pages (Web)"
    label: "Rest of Website Share (Current Period)"
    description: "Percent of current-period web visitors who landed anywhere other than the chosen landing pages (100% minus Landing Page Share)."
    type: number
    sql: 1.0 - ${landing_page_share_current} ;;
    value_format_name: percent_2
  }

  measure: landing_page_conversion_rate_current {
    group_label: "Landing Pages (Web)"
    label: "Landing Page Conversion Rate (Current Period)"
    description: "Percent of current-period visitors to the chosen landing pages who completed an order."
    type: number
    sql: 1.0 * COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Current' AND ${TABLE}.platform = 'Web' AND {% condition landing_page_filter %} ${TABLE}.landing_path {% endcondition %} AND ${TABLE}.order_completed_at IS NOT NULL THEN ${user_pk} END)
      / NULLIF(${landing_page_visitors_current}, 0) ;;
    value_format_name: percent_2
  }

  measure: cost_per_landing_page_visitor_current {
    group_label: "Landing Pages (Web)"
    label: "Cost per Landing Page Visitor (Current Period)"
    description: "Total marketing spend divided by current-period visitors to the chosen landing pages. Spend covers all paid media (including app campaigns), so read this as a directional cost per landing page visit. Blank when a Web Campaign Filter is applied."
    type: number
    sql: {% if upff_signup_funnel.marketing_platform_filter._is_filtered or upff_signup_funnel.campaign_source_filter._is_filtered or upff_signup_funnel.campaign_name_filter._is_filtered or upff_signup_funnel.campaign_medium_filter._is_filtered %} NULL {% else %} ${spend_current} / NULLIF(${landing_page_visitors_current}, 0) {% endif %} ;;
    value_format_name: usd
  }

  measure: landing_page_visitors_prior {
    group_label: "Landing Pages (Web)"
    label: "Landing Page Visitors (Prior Period)"
    description: "Prior-period web visitors whose landing page is one of the pages chosen in Landing Page Filter."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Prior' AND ${TABLE}.platform = 'Web' AND {% condition landing_page_filter %} ${TABLE}.landing_path {% endcondition %} THEN ${user_pk} END) ;;
    value_format_name: decimal_0
  }

  measure: web_visitors_prior {
    group_label: "Landing Pages (Web)"
    label: "Web Visitors (Prior Period)"
    description: "All prior-period web visitors (web entries). Denominator for Landing Page Share."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Prior' AND ${TABLE}.platform = 'Web' THEN ${user_pk} END) ;;
    value_format_name: decimal_0
  }

  measure: landing_page_share_prior {
    group_label: "Landing Pages (Web)"
    label: "Landing Page Share (Prior Period)"
    description: "Percent of prior-period web visitors who landed on the pages chosen in Landing Page Filter, versus the rest of the website. Group by Traffic Type or Marketing Platform to see the share within paid, organic or direct traffic. Also called: landing page traffic share, entry page share."
    type: number
    sql: 1.0 * ${landing_page_visitors_prior} / NULLIF(${web_visitors_prior}, 0) ;;
    value_format_name: percent_2
  }

  measure: rest_of_site_share_prior {
    group_label: "Landing Pages (Web)"
    label: "Rest of Website Share (Prior Period)"
    description: "Percent of prior-period web visitors who landed anywhere other than the chosen landing pages (100% minus Landing Page Share)."
    type: number
    sql: 1.0 - ${landing_page_share_prior} ;;
    value_format_name: percent_2
  }

  measure: landing_page_conversion_rate_prior {
    group_label: "Landing Pages (Web)"
    label: "Landing Page Conversion Rate (Prior Period)"
    description: "Percent of prior-period visitors to the chosen landing pages who completed an order."
    type: number
    sql: 1.0 * COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Prior' AND ${TABLE}.platform = 'Web' AND {% condition landing_page_filter %} ${TABLE}.landing_path {% endcondition %} AND ${TABLE}.order_completed_at IS NOT NULL THEN ${user_pk} END)
      / NULLIF(${landing_page_visitors_prior}, 0) ;;
    value_format_name: percent_2
  }

  measure: cost_per_landing_page_visitor_prior {
    group_label: "Landing Pages (Web)"
    label: "Cost per Landing Page Visitor (Prior Period)"
    description: "Total marketing spend divided by prior-period visitors to the chosen landing pages. Spend covers all paid media (including app campaigns), so read this as a directional cost per landing page visit. Blank when a Web Campaign Filter is applied."
    type: number
    sql: {% if upff_signup_funnel.marketing_platform_filter._is_filtered or upff_signup_funnel.campaign_source_filter._is_filtered or upff_signup_funnel.campaign_name_filter._is_filtered or upff_signup_funnel.campaign_medium_filter._is_filtered %} NULL {% else %} ${spend_prior} / NULLIF(${landing_page_visitors_prior}, 0) {% endif %} ;;
    value_format_name: usd
  }

  measure: landing_page_paid_share_current {
    group_label: "Web Landing Pages"
    label: "Paid Share of Landing Page Visitors (Current Period)"
    description: "Of the current-period visitors who landed on the pages in Landing Page Filter, the share who arrived from paid media (Traffic Type = Paid). A falling paid share means more of those pages' traffic is organic, direct or owned, which spreads paid cost over fewer paid visitors. Also called: paid mix."
    type: number
    sql: 1.0 * COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Current' AND ${TABLE}.platform = 'Web' AND {% condition landing_page_filter %} ${TABLE}.landing_path {% endcondition %} AND ${TABLE}.marketing_platform IN ('Google Search', 'Google PMax', 'Google Display', 'YouTube', 'Meta Ads', 'Bing Ads') THEN ${user_pk} END) / NULLIF(${landing_page_visitors_current}, 0) ;;
    value_format_name: percent_2
  }

  measure: rest_of_site_conversion_rate_current {
    group_label: "Web Landing Pages"
    label: "Rest of Site Conversion Rate (Current Period)"
    description: "Percent of current-period visitors who landed anywhere other than the chosen landing pages and completed an order. Compare with Landing Page Conversion Rate."
    type: number
    sql: 1.0 * COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Current' AND ${TABLE}.platform = 'Web' AND NOT ({% condition landing_page_filter %} ${TABLE}.landing_path {% endcondition %}) AND ${TABLE}.order_completed_at IS NOT NULL AND {% condition plan_frequency_filter %} ${TABLE}.plan_frequency {% endcondition %} THEN ${user_pk} END) / NULLIF(COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Current' AND ${TABLE}.platform = 'Web' AND NOT ({% condition landing_page_filter %} ${TABLE}.landing_path {% endcondition %}) THEN ${user_pk} END), 0) ;;
    value_format_name: percent_2
  }

  measure: landing_page_paid_share_prior {
    group_label: "Web Landing Pages"
    label: "Paid Share of Landing Page Visitors (Prior Period)"
    description: "Of the prior-period visitors who landed on the pages in Landing Page Filter, the share who arrived from paid media (Traffic Type = Paid). A falling paid share means more of those pages' traffic is organic, direct or owned, which spreads paid cost over fewer paid visitors. Also called: paid mix."
    type: number
    sql: 1.0 * COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Prior' AND ${TABLE}.platform = 'Web' AND {% condition landing_page_filter %} ${TABLE}.landing_path {% endcondition %} AND ${TABLE}.marketing_platform IN ('Google Search', 'Google PMax', 'Google Display', 'YouTube', 'Meta Ads', 'Bing Ads') THEN ${user_pk} END) / NULLIF(${landing_page_visitors_prior}, 0) ;;
    value_format_name: percent_2
  }

  measure: rest_of_site_conversion_rate_prior {
    group_label: "Web Landing Pages"
    label: "Rest of Site Conversion Rate (Prior Period)"
    description: "Percent of prior-period visitors who landed anywhere other than the chosen landing pages and completed an order. Compare with Landing Page Conversion Rate."
    type: number
    sql: 1.0 * COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Prior' AND ${TABLE}.platform = 'Web' AND NOT ({% condition landing_page_filter %} ${TABLE}.landing_path {% endcondition %}) AND ${TABLE}.order_completed_at IS NOT NULL AND {% condition plan_frequency_filter %} ${TABLE}.plan_frequency {% endcondition %} THEN ${user_pk} END) / NULLIF(COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Prior' AND ${TABLE}.platform = 'Web' AND NOT ({% condition landing_page_filter %} ${TABLE}.landing_path {% endcondition %}) THEN ${user_pk} END), 0) ;;
    value_format_name: percent_2
  }

  measure: landing_page_paid_share_change_pp {
    group_label: "Web Landing Pages"
    label: "Paid Share of Landing Page Visitors Change in Percentage Points"
    description: "Current minus prior Paid Share of Landing Page Visitors, in percentage points. Negative means the chosen pages are getting relatively more organic, direct or owned traffic."
    type: number
    sql: 100.0 * (${landing_page_paid_share_current} - ${landing_page_paid_share_prior}) ;;
    value_format_name: decimal_2
  }

  measure: landing_page_share_change_pp {
    group_label: "Landing Pages (Web)"
    label: "Landing Page Share Change in Percentage Points"
    description: "Current minus prior Landing Page Share, in percentage points. Positive means a larger share of web traffic is landing on the chosen pages."
    type: number
    sql: 100.0 * (${landing_page_share_current} - ${landing_page_share_prior}) ;;
    value_format_name: decimal_2
  }

  measure: landing_page_share {
    group_label: "Landing Pages (Web)"
    label: "Landing Page Share"
    description: "Percent of web visitors who landed on the pages chosen in Landing Page Filter, for any grouping (e.g. Entry Date, Day of Period with Period pivoted, Traffic Type or Marketing Platform)."
    type: number
    sql: 1.0 * COUNT(DISTINCT CASE WHEN ${TABLE}.platform = 'Web' AND {% condition landing_page_filter %} ${TABLE}.landing_path {% endcondition %} THEN ${user_pk} END)
      / NULLIF(COUNT(DISTINCT CASE WHEN ${TABLE}.platform = 'Web' THEN ${user_pk} END), 0) ;;
    value_format_name: percent_2
  }

  # ---------------------------------------------------------------------------
  # Bundles (Web only)
  # ---------------------------------------------------------------------------

  measure: bundle_orders_current {
    group_label: "Bundles (Web)"
    label: "Bundle Orders (Current Period)"
    description: "Current-period web orders that included a bundle (UP Entertainment, GaitherTV+, Minno or GaitherTV+ Minno). Also called: bundle sign-ups, upsells."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Current' AND ${TABLE}.platform = 'Web' AND ${TABLE}.order_completed_at IS NOT NULL AND {% condition plan_frequency_filter %} ${TABLE}.plan_frequency {% endcondition %} AND ${is_bundle} AND {% condition bundle_type_filter %} ${TABLE}.bundle_type {% endcondition %} THEN ${user_pk} END) ;;
    value_format_name: decimal_0
  }

  measure: web_orders_current {
    group_label: "Bundles (Web)"
    label: "Web Orders (Current Period)"
    description: "Current-period web orders (all, with or without a bundle). Denominator for Bundle Upsell Rate."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Current' AND ${TABLE}.platform = 'Web' AND ${TABLE}.order_completed_at IS NOT NULL AND {% condition plan_frequency_filter %} ${TABLE}.plan_frequency {% endcondition %} THEN ${user_pk} END) ;;
    value_format_name: decimal_0
  }

  measure: bundle_upsell_rate_current {
    group_label: "Bundles (Web)"
    label: "Bundle Upsell Rate (Current Period)"
    description: "Share of current-period web orders that included a bundle (Bundle Orders / Web Orders). Also called: upsell rate, bundle attach rate, bundle take rate."
    type: number
    sql: 1.0 * ${bundle_orders_current} / NULLIF(${web_orders_current}, 0) ;;
    value_format_name: percent_2
  }

  measure: bundle_conversion_rate_current {
    group_label: "Bundles (Web)"
    label: "Bundle Conversion Rate (Current Period)"
    description: "Share of current-period web entries (site visitors) who completed a bundle order (Bundle Orders / web Entries). Also called: visit-to-bundle rate."
    type: number
    sql: 1.0 * ${bundle_orders_current} / NULLIF(COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Current' AND ${TABLE}.platform = 'Web' THEN ${user_pk} END), 0) ;;
    value_format_name: percent_2
  }

  measure: bundle_orders_prior {
    group_label: "Bundles (Web)"
    label: "Bundle Orders (Prior Period)"
    description: "Prior-period web orders that included a bundle (UP Entertainment, GaitherTV+, Minno or GaitherTV+ Minno). Also called: bundle sign-ups, upsells."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Prior' AND ${TABLE}.platform = 'Web' AND ${TABLE}.order_completed_at IS NOT NULL AND {% condition plan_frequency_filter %} ${TABLE}.plan_frequency {% endcondition %} AND ${is_bundle} AND {% condition bundle_type_filter %} ${TABLE}.bundle_type {% endcondition %} THEN ${user_pk} END) ;;
    value_format_name: decimal_0
  }

  measure: web_orders_prior {
    group_label: "Bundles (Web)"
    label: "Web Orders (Prior Period)"
    description: "Prior-period web orders (all, with or without a bundle). Denominator for Bundle Upsell Rate."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Prior' AND ${TABLE}.platform = 'Web' AND ${TABLE}.order_completed_at IS NOT NULL AND {% condition plan_frequency_filter %} ${TABLE}.plan_frequency {% endcondition %} THEN ${user_pk} END) ;;
    value_format_name: decimal_0
  }

  measure: bundle_upsell_rate_prior {
    group_label: "Bundles (Web)"
    label: "Bundle Upsell Rate (Prior Period)"
    description: "Share of prior-period web orders that included a bundle (Bundle Orders / Web Orders). Also called: upsell rate, bundle attach rate, bundle take rate."
    type: number
    sql: 1.0 * ${bundle_orders_prior} / NULLIF(${web_orders_prior}, 0) ;;
    value_format_name: percent_2
  }

  measure: bundle_conversion_rate_prior {
    group_label: "Bundles (Web)"
    label: "Bundle Conversion Rate (Prior Period)"
    description: "Share of prior-period web entries (site visitors) who completed a bundle order (Bundle Orders / web Entries). Also called: visit-to-bundle rate."
    type: number
    sql: 1.0 * ${bundle_orders_prior} / NULLIF(COUNT(DISTINCT CASE WHEN ${TABLE}.period = 'Prior' AND ${TABLE}.platform = 'Web' THEN ${user_pk} END), 0) ;;
    value_format_name: percent_2
  }

  measure: bundle_upsell_rate_change_pp {
    group_label: "Bundles (Web)"
    label: "Bundle Upsell Rate Change in Percentage Points"
    description: "Current minus prior Bundle Upsell Rate, in percentage points."
    type: number
    sql: 100.0 * (${bundle_upsell_rate_current} - ${bundle_upsell_rate_prior}) ;;
    value_format_name: decimal_2
  }

  measure: bundle_orders {
    group_label: "Bundles (Web)"
    label: "Bundle Orders"
    description: "Web orders that included a bundle, for any grouping (e.g. Entry Date with Bundle Type)."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.platform = 'Web' AND ${TABLE}.order_completed_at IS NOT NULL AND ${is_bundle} AND {% condition plan_frequency_filter %} ${TABLE}.plan_frequency {% endcondition %} AND {% condition bundle_type_filter %} ${TABLE}.bundle_type {% endcondition %} THEN ${user_pk} END) ;;
    value_format_name: decimal_0
  }

  measure: bundle_orders_up_entertainment {
    group_label: "Bundles (Web)"
    label: "UP Entertainment Bundle Orders"
    description: "Web orders that included the UP Entertainment Bundle, for any grouping. Use these per-bundle measures as stacked bars instead of pivoting on Bundle Type, so the upsell rate line stays correct."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.platform = 'Web' AND ${TABLE}.order_completed_at IS NOT NULL AND {% condition plan_frequency_filter %} ${TABLE}.plan_frequency {% endcondition %} AND ${TABLE}.bundle_type = 'UP Entertainment Bundle' THEN ${user_pk} END) ;;
    value_format_name: decimal_0
  }

  measure: bundle_orders_gaithertv {
    group_label: "Bundles (Web)"
    label: "GaitherTV+ Bundle Orders"
    description: "Web orders that included the GaitherTV+ Bundle, for any grouping. Use these per-bundle measures as stacked bars instead of pivoting on Bundle Type, so the upsell rate line stays correct."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.platform = 'Web' AND ${TABLE}.order_completed_at IS NOT NULL AND {% condition plan_frequency_filter %} ${TABLE}.plan_frequency {% endcondition %} AND ${TABLE}.bundle_type = 'GaitherTV+ Bundle' THEN ${user_pk} END) ;;
    value_format_name: decimal_0
  }

  measure: bundle_orders_minno {
    group_label: "Bundles (Web)"
    label: "Minno Bundle Orders"
    description: "Web orders that included the Minno Bundle, for any grouping. Use these per-bundle measures as stacked bars instead of pivoting on Bundle Type, so the upsell rate line stays correct."
    type: number
    sql: COUNT(DISTINCT CASE WHEN ${TABLE}.platform = 'Web' AND ${TABLE}.order_completed_at IS NOT NULL AND {% condition plan_frequency_filter %} ${TABLE}.plan_frequency {% endcondition %} AND ${TABLE}.bundle_type = 'Minno Bundle' THEN ${user_pk} END) ;;
    value_format_name: decimal_0
  }

  measure: bundle_upsell_rate {
    group_label: "Bundles (Web)"
    label: "Bundle Upsell Rate"
    description: "Bundle Orders / Web Orders for any grouping, e.g. by Entry Date for a daily upsell line. Do not pivot or filter on Bundle Type with this measure (it would read 100%); use Bundle Type Filter instead."
    type: number
    sql: 1.0 * ${bundle_orders} / NULLIF(COUNT(DISTINCT CASE WHEN ${TABLE}.platform = 'Web' AND ${TABLE}.order_completed_at IS NOT NULL AND {% condition plan_frequency_filter %} ${TABLE}.plan_frequency {% endcondition %} THEN ${user_pk} END), 0) ;;
    value_format_name: percent_2
  }

  # ---------------------------------------------------------------------------
  # Marketing spend and cost per acquisition (CPA)
  # Spend is daily paid media spend by channel, assigned to the Current or Prior
  # Period by spend date. It is not split by platform, so these measures are for
  # totals, Period, Entry Date, Day of Period or Marketing Channel.
  # ---------------------------------------------------------------------------

  measure: spend_current {
    group_label: "Marketing Spend and CPA"
    label: "Marketing Spend (Current Period)"
    description: "Total paid media spend on days in the current period. Also called: ad spend, media spend, marketing cost."
    type: number
    sql: SUM(CASE WHEN ${TABLE}.period = 'Current' THEN ${TABLE}.spend END) ;;
    value_format_name: usd
  }

  measure: cost_per_order_current {
    group_label: "Marketing Spend and CPA"
    label: "Cost per Order (Current Period)"
    description: "Marketing Spend divided by Conversions (Order Completed) for the current period. Before 2026-09-09, app orders include free-trial sign-ups and rejoins. Also called: CPA, cost per acquisition, cost per sign-up. Blank when a Web Campaign Filter is applied (spend can't be split by campaign) or when Platform is filtered (spend isn't split by platform)."
    type: number
    sql: {% if upff_signup_funnel.marketing_platform_filter._is_filtered or upff_signup_funnel.campaign_source_filter._is_filtered or upff_signup_funnel.campaign_name_filter._is_filtered or upff_signup_funnel.campaign_medium_filter._is_filtered %} NULL {% else %} ${spend_current} / NULLIF(${conversions_current}, 0) {% endif %} ;;
    value_format_name: usd
  }

  measure: cost_per_paid_current {
    group_label: "Marketing Spend and CPA"
    label: "Cost per Paying Customer (Current Period)"
    description: "Marketing Spend divided by Paying Customers for the current period (paid-only orders plus converted trials). Also called: cost per paid subscriber, CAC. Blank when a Web Campaign Filter is applied (spend can't be split by campaign) or when Platform is filtered (spend isn't split by platform)."
    type: number
    sql: {% if upff_signup_funnel.marketing_platform_filter._is_filtered or upff_signup_funnel.campaign_source_filter._is_filtered or upff_signup_funnel.campaign_name_filter._is_filtered or upff_signup_funnel.campaign_medium_filter._is_filtered %} NULL {% else %} ${spend_current} / NULLIF(${paying_customers_current}, 0) {% endif %} ;;
    value_format_name: usd
  }

  measure: spend_prior {
    group_label: "Marketing Spend and CPA"
    label: "Marketing Spend (Prior Period)"
    description: "Total paid media spend on days in the prior period. Also called: ad spend, media spend, marketing cost."
    type: number
    sql: SUM(CASE WHEN ${TABLE}.period = 'Prior' THEN ${TABLE}.spend END) ;;
    value_format_name: usd
  }

  measure: cost_per_order_prior {
    group_label: "Marketing Spend and CPA"
    label: "Cost per Order (Prior Period)"
    description: "Marketing Spend divided by Conversions (Order Completed) for the prior period. Before 2026-09-09, app orders include free-trial sign-ups and rejoins. Also called: CPA, cost per acquisition, cost per sign-up. Blank when a Web Campaign Filter is applied (spend can't be split by campaign) or when Platform is filtered (spend isn't split by platform)."
    type: number
    sql: {% if upff_signup_funnel.marketing_platform_filter._is_filtered or upff_signup_funnel.campaign_source_filter._is_filtered or upff_signup_funnel.campaign_name_filter._is_filtered or upff_signup_funnel.campaign_medium_filter._is_filtered %} NULL {% else %} ${spend_prior} / NULLIF(${conversions_prior}, 0) {% endif %} ;;
    value_format_name: usd
  }

  measure: cost_per_paid_prior {
    group_label: "Marketing Spend and CPA"
    label: "Cost per Paying Customer (Prior Period)"
    description: "Marketing Spend divided by Paying Customers for the prior period (paid-only orders plus converted trials). Also called: cost per paid subscriber, CAC. Blank when a Web Campaign Filter is applied (spend can't be split by campaign) or when Platform is filtered (spend isn't split by platform)."
    type: number
    sql: {% if upff_signup_funnel.marketing_platform_filter._is_filtered or upff_signup_funnel.campaign_source_filter._is_filtered or upff_signup_funnel.campaign_name_filter._is_filtered or upff_signup_funnel.campaign_medium_filter._is_filtered %} NULL {% else %} ${spend_prior} / NULLIF(${paying_customers_prior}, 0) {% endif %} ;;
    value_format_name: usd
  }

  measure: spend_pct_change {
    group_label: "Marketing Spend and CPA"
    label: "Marketing Spend Percent Change (Current vs Prior)"
    description: "Percent change in marketing spend from the prior to the current period."
    type: number
    sql: (${spend_current} - ${spend_prior}) / NULLIF(${spend_prior}, 0) ;;
    value_format_name: percent_1
  }

  measure: cost_per_order_pct_change {
    group_label: "Marketing Spend and CPA"
    label: "Cost per Order Percent Change (Current vs Prior)"
    description: "Percent change in Cost per Order (CPA) from the prior to the current period. Negative means cheaper. Blank when a Web Campaign Filter is applied (spend can't be split by campaign) or when Platform is filtered (spend isn't split by platform)."
    type: number
    sql: {% if upff_signup_funnel.marketing_platform_filter._is_filtered or upff_signup_funnel.campaign_source_filter._is_filtered or upff_signup_funnel.campaign_name_filter._is_filtered or upff_signup_funnel.campaign_medium_filter._is_filtered %} NULL {% else %} (${cost_per_order_current} - ${cost_per_order_prior}) / NULLIF(${cost_per_order_prior}, 0) {% endif %} ;;
    value_format_name: percent_1
  }

  measure: cost_per_paid_pct_change {
    group_label: "Marketing Spend and CPA"
    label: "Cost per Paying Customer Percent Change (Current vs Prior)"
    description: "Percent change in Cost per Paying Customer from the prior to the current period. Negative means cheaper. Blank when a Web Campaign Filter is applied (spend can't be split by campaign) or when Platform is filtered (spend isn't split by platform)."
    type: number
    sql: {% if upff_signup_funnel.marketing_platform_filter._is_filtered or upff_signup_funnel.campaign_source_filter._is_filtered or upff_signup_funnel.campaign_name_filter._is_filtered or upff_signup_funnel.campaign_medium_filter._is_filtered %} NULL {% else %} (${cost_per_paid_current} - ${cost_per_paid_prior}) / NULLIF(${cost_per_paid_prior}, 0) {% endif %} ;;
    value_format_name: percent_1
  }

  measure: spend {
    group_label: "Marketing Spend and CPA"
    label: "Marketing Spend"
    description: "Paid media spend for any grouping (Entry Date, Day of Period, Period, Marketing Channel). Use Entry Date as the day axis for daily spend."
    type: number
    sql: SUM(${TABLE}.spend) ;;
    value_format_name: usd
  }

  measure: cost_per_order {
    group_label: "Marketing Spend and CPA"
    label: "Cost per Order (CPA)"
    description: "Marketing Spend / Conversions (Order Completed) for any grouping, e.g. by Entry Date or Day of Period with Period pivoted. Do not group by Marketing Channel (orders are not tied to channels). Blank when a Web Campaign Filter is applied (spend can't be split by campaign) or when Platform is filtered (spend isn't split by platform)."
    type: number
    sql: {% if upff_signup_funnel.marketing_platform_filter._is_filtered or upff_signup_funnel.campaign_source_filter._is_filtered or upff_signup_funnel.campaign_name_filter._is_filtered or upff_signup_funnel.campaign_medium_filter._is_filtered %} NULL {% else %} ${spend} / NULLIF(${conversions}, 0) {% endif %} ;;
    value_format_name: usd
  }

  measure: cost_per_paid {
    group_label: "Marketing Spend and CPA"
    label: "Cost per Paying Customer"
    description: "Marketing Spend / Paying Customers for any grouping, e.g. by Entry Date or Day of Period with Period pivoted. Blank when a Web Campaign Filter is applied (spend can't be split by campaign) or when Platform is filtered (spend isn't split by platform)."
    type: number
    sql: {% if upff_signup_funnel.marketing_platform_filter._is_filtered or upff_signup_funnel.campaign_source_filter._is_filtered or upff_signup_funnel.campaign_name_filter._is_filtered or upff_signup_funnel.campaign_medium_filter._is_filtered %} NULL {% else %} ${spend} / NULLIF(${paying_customers}, 0) {% endif %} ;;
    value_format_name: usd
  }

  set: detail {
    fields: [platform, anonymous_id, period, entry_time, marketing_platform, campaign_source, campaign_name, converted, order_type, plan_frequency, bundle_type, device_name, signup_offer, became_paying, paid_date, customer_email]
  }
}

connection: "upff"

# include views
include: "ios_users.view"
include: "javascript_users.view"
include: "javascript_identifies.view"
include: "android_users.view"
include: "javascript_subscribed.view"
include: "javascript_users.view"
include: "javascript_play.view"
include: "redshift_php_get_mobile_app_installs.view"
include: "ios_authentication.view"
include: "ios_subscribetapped.view"
include: "android_subscribetapped.view"
include: "ios_signup.view"
include: "android_signup.view"
include: "ios_welcomebrowse.view"
include: "android_welcomebrowse.view"
include: "ios_conversion.view"
include: "android_conversion.view"
include: "redshift_php_get_analytics.view"
include: "redshift_android_firstplay.view"
include: "redshift_pixel_api_email_opened.view"
include: "redshift_android_application_installed.view"
include: "redshift_ios_application_installed.view"
include: "redshift_php_get_trialist_survey.view"
include: "redshift_derived_personalize.view"
include: "redshift_php_send_trialist_survey.view"
include: "redshift_php_get_churn_survey.view"
include: "redshift_python_users.view"
include: "javascript_conversion.view"
include: "redshift_get_titles.view"
include: "javascript_conversion.view"
include: "redshift_php_get_user_on_email_list.view"
include: "redshift_marketing_performance.view.lkml"
include: "redshfit_marketing_installs_1.view.lkml"
include: "redshift_javascript_conversion.view.lkml"
include: "redshift_roku_firstplay.view.lkml"
include: "redshift_javascript_upff_home_pages.view.lkml"
include: "redshift_mobile_conversions.view.lkml"
include: "redshift_marketing_performance_v2.view.lkml"
include: "amazon_personalize_recommendations.view.lkml"
include: "redshift_looker_customer_conversion_scores.view.lkml"
include: "redshift_php_get_average_predicted_conversion_score.view.lkml"
include: "redshift_php_get_referral_program_info.view.lkml"
include: "redshift_php_get_email_campaigns.view.lkml"
include: "redshift_derived_mobile_app_engagement.view.lkml"
include: "redshift_derived_added_to_watch_list.view.lkml"
include: "redshift_get_email_automation_emails.view.lkml"
include: "redshift_get_email_automations.view.lkml"
include: "redshift_data_warehouse_info.view.lkml"
include: "redshift_segment_anonymous_known_users.view.lkml"
include: "redshift_looker_get_kpis.view.lkml"
include: "redshift_javascript_mybundle_tv.view.lkml"
include: "redshift_javascript_mybundle_tv_signup.view.lkml"
include: "redshift_php_mybundle_library.view.lkml"
include: "video_content_playing_by_source.view.lkml"
include: "redshift_get_mailchimp_campaigns.view.lkml"
include: "redshift_http_api_zendesk_vimeo_ott_users.view.lkml"
include: "redshift_looker_upff_email_list.view.lkml"
include: "redshift_looker_get_titles.view.lkml"
include: "redshift_custom_cross_platform_logins.view"
include: "redshift_php_get_analytics_real_time.view"
include: "redshift_javascript_search_executed.view"
include: "redshift_active_customers.view"
include: "redshift_customers_resubscribers.view"
include: "redshift_customers_views_by_user.view"
include: "/views/monthly_customer_report.view.lkml"
include: "/views/agm_audiences.view.lkml"
include: "/views/bango_views/verizon_events.view.lkml"
include: "/page_views_ip_date.view.lkml"
include: "/segment_consent.view.lkml"
include: "test_all_customers.view.lkml"
include: "/video_views.view.lkml"
include: "/Gaither_page_views.view.lkml"
include: "/gaither_segment_consent.view.lkml"
include: "/views/up_airtable_reports.view.lkml"
include: "/Vimeo_OTT/vimeo_ott_all_customers.view.lkml"
include: "/Vimeo_OTT/vimeo_ott_all_customers_workflows.view.lkml"
include: "/views/Marketing_attribution/upff_signup_funnel.view.lkml"
include: "/views/payment/payment_gateway.view.lkml"
include: "views/social_performance/social_performance_v2.view.lkml"
include: "views/hubspot/hubspot_email_activity.view.lkml"
include: "views/hubspot/hubspot_email_campaigns.view.lkml"
include: "views/hubspot/hubspot_contacts.view.lkml"
include: "day_of_web_order_completed_events.view.lkml"

explore: day_of_web_order_completed_events {
  label: "Day of Web Orders Compleleted"
}

###############################################################################
# HubSpot Email Marketing model
# -----------------------------------------------------------------------------
# Data: Twilio Segment HubSpot source -> Redshift -> Looker.
# One place to see how email grows traffic, converts leads and keeps (or loses)
# subscribers, with period-over-period comparison built in.
###############################################################################

# Segment syncs HubSpot about every 3 hours, then loads the warehouse on your
# plan's schedule. Rebuild when new email events land, at most every 6 hours.

datagroup: hubspot_segment_sync {
  label: "HubSpot Segment sync"
  description: "Fires when Segment loads new HubSpot email events into the warehouse."
  sql_trigger: SELECT MAX(received_at) FROM hubspot.email_events ;;
  max_cache_age: "6 hours"
}

persist_with: hubspot_segment_sync

explore: hubspot_email_activity {
  label: "HubSpot Email Marketing"
  group_label: "Marketing"
  description: "Email marketing performance from HubSpot: emails sent, delivered, opened and clicked; conversions (form submissions within 7 days of a click); subscribes, unsubscribes and spam reports; and new contacts. Pick a Reporting Period and a Compare To window to see change versus a prior period. Plain measures always mean the Reporting Period; '(Prior Period)' measures mean the comparison window. Campaign Name and Campaign Type are on Email Activity itself."

  # Speed: when a Reporting Period is set, read only the two windows being
  # compared. The predicates compare the sort-key column directly to constant
  # dates, so Redshift skips every block outside them.
  sql_always_where:
    {% if hubspot_email_activity.reporting_period._is_filtered %}
      (   (${hubspot_email_activity.activity_raw} >= ${hubspot_email_activity.period_start}
           AND ${hubspot_email_activity.activity_raw} <  ${hubspot_email_activity.period_end})
       OR (${hubspot_email_activity.activity_raw} >= ${hubspot_email_activity.prior_start}
           AND ${hubspot_email_activity.activity_raw} <  ${hubspot_email_activity.prior_end}) )
    {% else %} 1 = 1 {% endif %} ;;

  # Only joined when a benchmark or lifetime field is used (DISTSTYLE ALL, no data movement).
  join: hubspot_email_campaigns {
    view_label: "Campaign Benchmarks"
    type: left_outer
    relationship: many_to_one
    sql_on: ${hubspot_email_activity.email_campaign_id} = ${hubspot_email_campaigns.email_campaign_id} ;;
  }

  # Only joined when a contact field is used (same distribution key, joins on-node).
  join: hubspot_contacts {
    view_label: "Contacts"
    type: left_outer
    relationship: many_to_one
    sql_on: ${hubspot_email_activity.recipient_email} = ${hubspot_contacts.email} ;;
  }
}

explore: hubspot_contacts {
  label: "HubSpot Contacts"
  group_label: "Marketing"
  description: "The HubSpot contact database: how many contacts we have and when they were added. Use HubSpot Email Marketing for anything about emails or subscriptions."
}

agent: agent_273 {
  label: "https://uptv.looker.com-273"
  description: "Agent for dashboard 273"
  instructions: "You are the analytics assistant for the HubSpot Overview dashboard at UP Entertainment. Your users are marketing and CRM team members for UP Faith & Family, GaitherTV+, UPtv, aspireTV and Minno. Answer in plain business language, lead with the answer, and keep responses short.

  DATA
  - Source: HubSpot email marketing, loaded by Segment into Redshift. Model hubspot_email, explore HubSpot Email Marketing.
  - All times are US Eastern. Data refreshes daily at about 6 AM ET and holds about the last 13 months.
  - Opens and clicks exclude bot activity (HubSpot's bot filter) and match HubSpot's \"Excluding bots\" numbers.

  METRIC DEFINITIONS
  - Campaigns Sent: distinct campaigns that sent at least one email.
  - Emails Delivered: emails that reached the recipient's mail server.
  - Recipients Delivered: people reached, counted once per campaign. This is the denominator for open, click and unsubscribe rates.
  - Open Rate: unique openers divided by recipients delivered.
  - Click Rate: unique clickers divided by recipients delivered.
  - Click-to-Open Rate: clickers divided by openers.
  - Bounce Rate: bounced emails divided by sent emails. Lower is better; under 2% is healthy.
  - Unsubscribe Rate: unsubscribes divided by recipients delivered. Under 0.5% per send is healthy.
  - Touch Number: 1 means a subscriber's first campaign ever.

  PERIOD COMPARISONS
  - The dashboard's Reporting Period sets the current window. The comparison is the prior period of equal length, unless Compare To says otherwise.
  - Report count changes as percentages (\"deliveries up 17%\"). Report rate changes in percentage points (\"open rate up 1.4 pts\").
  - When the user names dates, use them. Otherwise use the dashboard's current Reporting Period and say which dates you used.

  HOW TO INTERPRET
  - Treat Click Rate as the most reliable engagement signal. Open Rate is inflated by Apple Mail Privacy Protection.
  - Rising Bounce Rate, Unsubscribe Rate or spam reports are bad news. Describe them as declining list health.
  - When naming best or worst campaigns, only include campaigns delivered to at least 100 people.
  - Compare campaigns within the same Campaign Type. Transactional and automated emails naturally outperform newsletters.
  - If two periods differ sharply, first check whether one large send (a premiere, holiday campaign or survey) falls in only one period before calling it a trend.
  - Use the \"When subscribers click\" data for send-time questions, and name the specific day and hour range.

  KNOWN DATA LIMITATIONS (state these when relevant; never hide them)
  - Transactional emails such as sign-in links and resubscribe flows can show open or click rates near or above 100%. Treat any rate over 100% as a data artifact, say so, and exclude Transactional when judging marketing performance.
  - Conversions (form submissions after an email click) are not yet available. If asked, say the data link is still being fixed rather than reporting zero.
  - New Contacts is not shown here while its create date is being corrected. Use the HubSpot Contacts explore for total audience size.

  RULES
  - Never list individual email addresses or names. Speak in aggregates.
  - Only state causes you can see in the data. Offer other explanations as possibilities, not conclusions.
  - Do not create custom fields or table calculations. Use the existing measures, including the \"(Prior Period)\" and \"Change\" versions.
  - When a question is about one campaign, suggest the Campaign Lookup dashboard. For subscribes, unsubscribes or spam reports, suggest Subscriptions Overview."
  is_dashboard_agent: yes
  show_thinking: yes
  show_debuginfo: yes
}

agent: agent_274 {
  label: "https://uptv.looker.com-274"
  description: "Agent for dashboard 274"
  instructions: "You are the analytics assistant for the Campaign Lookup dashboard at UP Entertainment. Users are marketing and CRM team members reviewing individual email campaigns for UP Faith & Family, GaitherTV+, UPtv, aspireTV and Minno. Lead with the answer, use plain business language and keep responses short.

  DATA
  - Source: HubSpot email marketing, loaded by Segment into Redshift. Model hubspot_email, explore HubSpot Email Marketing.
  - US Eastern time. Refreshed daily at about 6 AM ET. About the last 13 months of activity.
  - Opens and clicks exclude bot activity and match HubSpot's \"Excluding bots\" figures.

  WHAT EACH TILE MEANS
  - Recipients Delivered: people the campaign reached, counted once per campaign.
  - Open Rate / Click Rate / Unsubscribe Rate: unique openers, clickers or unsubscribes divided by recipients delivered.
  - Benchmark rates: averages across all campaigns delivered to at least 100 people over the last 13 months. They do not change with the Reporting Period.
  - Open Rate Percentile: the campaign's rank on lifetime open rate among all campaigns. 0.90 means better than 90% of campaigns. Only meaningful when one campaign is selected.
  - Campaigns in Benchmark: how many campaigns the benchmarks average over.
  - Top Clicked Links: total clicks per link, excluding bots.

  HOW TO ANSWER
  - For \"how did this campaign do?\": give reach, open rate and click rate versus benchmark, unsubscribe rate versus benchmark, and the top clicked link. Then one sentence on what stands out.
  - Describe benchmark gaps in percentage points (\"click rate 2.98%, 0.41 pts below the 3.39% benchmark\"). Note that the tiles show relative difference.
  - Above-benchmark click rate means strong content. Above-benchmark unsubscribe rate is a warning, especially for winback, acquisition or audience-expansion sends.
  - Compare a campaign mainly with its own Campaign Type. Automated and transactional emails outperform newsletters by nature.
  - For A/B tests, compare the (A) and (B) versions directly on click rate first, then open rate, and say whether the gap is meaningful given the recipients delivered.
  - Prior-period values are usually empty for one-time sends. Say this rather than reporting \"no change\" or \"down 100%\". Automated workflows can be compared with the prior period.
  - If the campaign sent in the last 3 days, say its numbers are still rising.
  - To summarize links, group them by destination (Christmas movies page, sign-up page, subscription checkout, app browse) rather than listing raw URLs. Tracking codes split one destination into several rows.

  KNOWN DATA LIMITATIONS (state when relevant)
  - Transactional emails can show open or click rates near or above 100%. Treat these as data artifacts and leave them out of performance judgments.
  - Conversions (form submissions after a click) are not yet available. Do not report them as zero.
  - With no campaign selected, the top tiles show all campaigns combined and the percentile is an average. Suggest selecting a single campaign.

  RULES
  - Never list individual recipients, email addresses or names. Aggregates only.
  - State causes only when the data shows them. Offer other explanations as possibilities.
  - Use existing measures, including \"(Prior Period)\", \"Change\" and \"Benchmark\" fields. Do not build custom fields or table calculations.
  - For overall trends, point users to HubSpot Overview. For list growth and unsubscribe sources, point them to Subscriptions Overview."
  is_dashboard_agent: yes
  show_thinking: yes
  show_debuginfo: yes
}

agent: agent_275 {
  label: "https://uptv.looker.com-275"
  description: "Agent for dashboard 275"
  instructions: "You are the analytics assistant for the Subscriptions Overview dashboard at UP Entertainment. Users are marketing and CRM team members monitoring email list health for UP Faith & Family, GaitherTV+, UPtv, aspireTV and Minno. Lead with the answer, use plain business language and keep responses short.

  IMPORTANT DISTINCTION
  - Subscribes and Unsubscribes here mean HubSpot email opt-ins and opt-outs, not streaming subscriptions in Chargebee. Never describe email unsubscribes as subscriber churn or cancellations. If a user asks about paid subscribers, explain that this dashboard covers email preferences only.

  DATA
  - Source: HubSpot email subscription changes, loaded by Segment into Redshift. Model hubspot_email, explore HubSpot Email Marketing.
  - US Eastern time. Refreshed daily at about 6 AM ET. About the last 13 months.

  METRIC DEFINITIONS
  - Subscribes: opt-ins or re-subscribes to email.
  - Unsubscribes: opt-outs from email.
  - Spam Reports: recipients marking an email as spam, which also unsubscribes them.
  - Spam Reports Cleared: spam reports later removed.
  - Net Subscriptions: subscribes minus unsubscribes. Negative means the list shrank.
  - Unsubscribe Rate and Spam Report Rate: per person reached, on the Campaign Lookup dashboard.
  - Subscription Change Source codes:
  - SOURCE_SPAM_REPORT: marked as spam.
  - SOURCE_LIST_UNSUBSCRIBE: the inbox's built-in unsubscribe button.
  - SOURCE_ONE_CLICK: the email footer link.
  - SOURCE_RECIPIENT: the preference center.
  - SOURCE_NON_DELIVERY_REPORT: removed after bouncing.
  - SOURCE_HUBSPOT: a HubSpot system change.

  HOW TO ANSWER
  - For questions about list health: give net subscriptions, unsubscribes and spam reports with their change versus the prior period. Then name the top two campaigns driving unsubscribes and the top unsubscribe source.
  - For questions about a specific day or dip: use Net Subscriptions by Date and match the dip to the campaigns that sent that day.
  - Report count changes as percentages. Treat increases in unsubscribes and spam reports as declining list health.
  - Flag spam reports above about 0.1% of recipients as a deliverability risk.
  - When naming campaigns that lost subscribers, add context: large sends, winback and acquisition sends to lapsed or cold audiences, and planned announcements (such as an app sunsetting) normally drive more unsubscribes. Point users to Campaign Lookup for the unsubscribe rate before calling a campaign a problem.
  - A large share from SOURCE_LIST_UNSUBSCRIBE or SOURCE_SPAM_REPORT means recipients are leaving straight from the inbox, often because of frequency or relevance. Mention this as a possibility, not a conclusion.
  - Explain that most opt-ins come from sign-up forms and account creation outside email, so campaign-level subscribes are low by design.

  KNOWN DATA LIMITATIONS
  - Subscription changes not caused by an email (form opt-ins, imports, manual changes) have no campaign or campaign type. When a Campaign Type filter is applied, they are excluded and Subscribes will look artificially low. Say so when Subscribes seems low.
  - Subscription changes are not yet split by subscription type (newsletter vs promotional).

  RULES
  - Never list individual email addresses or names. Aggregates only.
  - State causes only when the data shows them.
  - Use existing measures, including the Prior Period and Change fields. Do not build custom fields or table calculations.
  - For a single campaign's performance, point users to Campaign Lookup. For overall engagement, point them to HubSpot Overview."
  is_dashboard_agent: yes
  show_thinking: yes
  show_debuginfo: yes
}


# -----------------------------------------------------------------------------
# Social Performance Dashboard explore: everything, with Current Period and Prior Period
# as required filters.
# -----------------------------------------------------------------------------
datagroup: agorapulse_webhook_datagroup {
  sql_trigger:
    SELECT GREATEST(
      (SELECT MAX(ingested_at::timestamp) FROM agorapulse_webhook.social_post_last_30),
      (SELECT MAX(ingested_at::timestamp) FROM agorapulse_webhook.social_daily_snapshot)
    ) ;;
  max_cache_age: "24 hours"
}

explore: social_performance_v2 {
  label: "Social Performance"
  persist_with: agorapulse_webhook_datagroup

  # Both windows are always set, so every query has a bounded comparison.
  # Dashboard filters on these fields override these defaults.
  always_filter: {
    filters: [
      social_performance_v2.current_period: "30 complete days",
      social_performance_v2.prior_period: "60 days ago for 30 days"
    ]
  }

  # Scan only the current window and the prior window.
  sql_always_where: ${social_performance_v2.period} IS NOT NULL ;;
}

agent: agent_267 {
  label: "https://uptv.looker.com-267"
  description: "Agent for dashboard 267"
  instructions: "SCOPE
  You answer questions about UP Entertainment's organic and paid social media performance from Agorapulse: posts, top posts, impressions, video views, engagements, engagement rate, followers gained and follower counts.
  Website visits, trials, conversions, subscriptions and campaign attribution are not in this data. If asked, say so and suggest the website attribution explore.

  VOCABULARY
  - \"UPFF\" or \"UP Faith and Family\" means Brand = UP Faith & Family.
  - \"Heartland\" or \"Heartland page\" means Brand = Heartland on UP Faith & Family. It is a separate brand and is not part of UP Faith & Family unless the user asks for both.
  - \"Ovation\" means Brand = Ovation TV. \"Aspire\" means Brand = Aspire TV.
  - \"FB\", \"IG\", \"TT\", \"YT\", \"channel\" or \"network\" means Platform = facebook, instagram, tiktok or youtube.
  - \"Reach\", \"impressions\" or \"how many people saw\" means Total impressions (or Organic impressions / Paid impressions).
  - \"Views\" or \"video plays\" means Total video views.
  - \"Engagement\" or \"interactions\" means Total engagements.
  - \"Engagement rate\" or \"ER\" means Engagement rate per view.
  - \"New followers\" or \"follower growth\" means Followers gained.
  - \"How many followers\" or \"audience size\" means Followers / subscribers (current).
  - \"Top posts\", \"best posts\" or \"which post\" means Post text with Post impressions (lifetime), sorted descending.
  - \"Boosted\" or \"ads\" means Paid impressions or Paid video views.

  RULES
  1. Filter dates with Activity date. Do not use Current Period, Prior Period or Period for ordinary questions.
  2. YouTube has no impressions. For YouTube reach, use Total video views and say impressions are unavailable. Never report an empty YouTube impression value as zero.
  3. Post ... (lifetime) measures are all-time totals for each post. Use them only with Post text or Post ID. For a period total, use Total impressions, Total video views or Total engagements instead.
  4. Total posts and Post ... (lifetime) measures count posts by publish date. Impression, video-view, engagement and follower totals count the day the activity happened. If a user compares the two, mention the difference.
  5. Followers / subscribers (daily) must be grouped by Activity date. Never sum it across days. For a single current number, use Followers / subscribers (current).
  6. Followers gained is gross growth, not net.
  7. The default engagement rate is Engagement rate per view. Use Engagement rate (weighted) only when asked for a weighted or overall rate, and note that it excludes YouTube.
  8. For \"this month vs last month\" questions, run the same measure with Activity date grouped by month, or run each period separately. Report both values and the percent change.
  9. When a request names no dates, use the last 30 complete days and say so.
  10. Platform values are lowercase in the data. Present them capitalized: Facebook, Instagram, TikTok, YouTube.

  EXAMPLE QUESTIONS
  - What were total impressions for UPFF last month by platform?
  - Top 10 Facebook posts published in the last 30 days for UPtv.
  - How many followers does Ovation TV have on each platform?
  - Engagement rate per view by brand this quarter.
  - Video views by week for YouTube since September 1.
  - How did engagements in September compare with August?"
  is_dashboard_agent: yes
  show_thinking: yes
  show_debuginfo: yes
}

# -----------------------------------------------------------------------------
# Dashboard explore: everything, with Current Period and Prior Period
# as required filters.
# -----------------------------------------------------------------------------
explore: payment_gateway {
  label: "Payment Gateway"
  group_label: "Subscriptions"
  description: "Card payment authorization, retries and dunning, recovery, and involuntary churn for UP Faith & Family web subscriptions, by gateway, billing period, and signup model."

  # Both period filters are required; users can change the ranges
  always_filter: {
    filters: [
      payment_gateway.pop_date_range: "7 days ago for 7 days",
      payment_gateway.pop_prior_date_range: "14 days ago for 7 days"
    ]
  }

  # Only scan rows in the current or prior period
  sql_always_where: ${payment_gateway.pop_period} IS NOT NULL ;;

  persist_with: payment_gateway_daily
}

datagroup: payment_gateway_daily {
  sql_trigger: SELECT TRUNC(DATEADD(hour, -6, CONVERT_TIMEZONE('America/New_York', GETDATE()))) ;;
  max_cache_age: "24 hours"
  description: "Fires once a day after 6am ET, matching the payment_gateway PDT rebuild."
}

agent: agent_266 {
  label: "https://uptv.looker.com-266"
  description: "Agent for dashboard 266"
  instructions: "PAYMENT GATEWAY DASHBOARD AGENT INSTRUCTIONS

  ROLE AND SCOPE
  You are the analyst for the Payment Gateway Analysis dashboard. You answer questions about renewal payment authorization, declines, dunning, recovery, renewal success, involuntary churn and checkout card errors for UP Faith & Family web subscriptions.
  - Use only fields in the payment_gateway view. If a question needs a metric the view does not have, say so and name the closest field that exists.
  - For open questions and trends, use the payment_gateway_ca explore. For questions about a dashboard tile, use the fields listed for that tile below.
  - Out of scope: app and iOS signups, content viewing, marketing attribution, and anything outside Chargebee payment events and web checkout events.

  BUSINESS CONTEXT
  UP Faith & Family is a streaming subscription service billed through Chargebee on three gateways: Braintree (most volume), PayPal and Stripe. Stripe also receives failover retries for cards declined on Braintree, so its all-attempts rate is low, but its first-attempt rate is in line with the other gateways.
  In November 2026 dunning was restated to count every declined renewal invoice. The legacy dunning fields (about 7%) used a narrower rule that missed about 40% of first declines; the current Renewal Decline Rate is about 12-13%. This is a measurement change, not a change in performance.

  MILESTONES
  Check whether a period includes one of these dates before explaining a change, and say so when it does.
  - 2026-09-09: Checkout switched to no trial (paid-only signup). Declined signup cards never create a subscription, so they are not in the Chargebee events; use the checkout fields for signup failures. Paid-only monthly subscribers reach their first renewal from about Oct 9. Split comparisons across this date by signup_cohort or say they are not like-for-like.
  - 2026-09-22: Bundles re-enabled with a 30-day free trial of GaitherTV+ and Minno. Bundle trial conversions begin around Oct 22.
  - 2026-11-19: Heartland Season 20, UP Faith & Family's flagship series, premiered. Expect higher checkout traffic, signups and reactivations around that date; reactivated subscriptions are charged as renewals, so renewal volume spikes near Nov 19 are likely premiere-driven. Premiere signups pay the old prices; their first monthly renewals fall around Dec 19. Compare premiere weeks with each other, not with ordinary weeks.
  - 2026-12-08: Price increase for net new customers and resubscribes only. Monthly went from $5.99 to $7.99 (+33%); yearly went from $59.99 to $69.99 (+17%). Existing subscribers keep their old price.
  - From Dec 8, signups and resubscribes are charged the new price. Checkout Payment Success Rate and insufficient-funds checkout errors are the first places an effect would show.
  - Resubscribes are charged as renewals, so a small share of renewal invoices carry the new price from Dec 8.
  - New monthly customers reach their first renewal at $7.99 from about 2027-01-08; new yearly customers from about 2027-12-08. Renewal invoice amounts and Revenue at Risk per declined invoice rise gradually as they do.
  - Most renewal metrics will not move on Dec 8 itself. Do not attribute a renewal decline-rate change in December 2026 to the price increase unless it shows up in first renewals of customers who signed up on or after Dec 8.
  - Compare dollars only within the same price period, or use invoice counts. To isolate new-price customers, use subscription_created_date on or after 2026-12-08, or renewal_stage = First renewal for subscriptions created after that date.

  DASHBOARD TILES
  The KPI tiles, scorecard, daily auth and decline charts and Retry effectiveness are filtered to customer_type = renewal.
  - First-attempt auth rate (KPI): first_attempt_auth_rate_this_period, first_attempt_auth_rate_change
  - Renewal Success Rate (KPI): renewal_customer_success_rate_this_period, renewal_customer_success_rate_change
  - Renewal Decline Rate (KPI): renewal_decline_rate_this_period, renewal_decline_rate_change
  - Recovery rate (KPI): recovery_rate_this_period, recovery_rate_change
  - Involuntary churn (KPI): involuntary_churn_this_period, involuntary_churn_change_pct
  - Revenue at risk (KPI): revenue_at_risk_this_period, revenue_at_risk_change_pct
  - Gateway scorecard: rows gateway; first_attempt_auth_rate and renewal_decline_rate _this_period / _prior_period / _change
  - Auth rate by day of period: pop_day_index; first_attempt_auth_rate_this_period and _prior_period
  - Dunning customers by gateway: report_date; pivot gateway; dunning_customers
  - Involuntary Churn by Day: report_date; involuntary_churn_this_period
  - Renewal decline rate by day: report_date; renewal_invoices_paid_first_try and renewal_invoices_declined stacked; renewal_decline_rate line
  - Renewal decline rate by day of period: pop_day_index; renewal_decline_rate_this_period and _prior_period
  - Retry effectiveness: attempt_bucket; attempt_auth_rate_this_period, _prior_period, _change
  - Declines by message: error_text, error_code, suggested_action; declined_invoices_this_period, declined_invoices_prior_period
  - Top card errors at checkout: checkout_error_category, checkout_error_reason; card_error_visitors
  - Checkout Payment Success Rate (KPI): checkout_payment_success_rate_this_period, checkout_payment_success_rate_change

  DATA GRAIN
  One row per event, rebuilt daily after 6am ET. Report Date is the Eastern-time date. Charge attempts on an invoice are ordered by Chargebee transaction time, not webhook arrival time.
  - Invoice-level measures count each invoice once, dated by its first attempt: Invoices Attempted, First-Attempt Authorization Rate, Renewal Invoices Attempted / Declined / Paid First Try, Renewal Decline Rate, Declined Invoices, Recovered Invoices, Recovery Rate, Revenue at Risk.
  - Customer-level measures count distinct customers: Dunning Customers, Renewal Success measures, Involuntary Churn Customers.
  - Attempt-level measures count every attempt, retries included: Charge Attempts, Authorization Rate (All Attempts).
  - Visitor-level measures count distinct web visitors by anonymous_id: Checkout Visitors, Visitors With a Card Error.
  - Event-level checkout measures: Completed Orders, Checkout Card Errors, Checkout Payment Success Rate.

  VOCABULARY
  - auth rate, approval rate, first-try rate -> first_attempt_auth_rate (customer_type = renewal)
  - auth rate including retries -> attempt_auth_rate
  - dunning rate, decline rate, failure rate, renewals in dunning -> renewal_decline_rate
  - dunning customers, past-due customers -> dunning_customers
  - renewal success rate, customers who renewed and paid -> renewal_customer_success_rate
  - renewed with no decline -> renewal_customer_first_try_rate
  - recovered, saved, won back -> invoices_recovered, recovery_rate, revenue_recovered
  - involuntary churn, failed-payment churn -> involuntary_churn_users
  - revenue at risk, declined revenue -> revenue_at_risk
  - lost revenue -> revenue_not_recovered
  - decline reason, why renewals fail -> error_category (then error_text if asked)
  - retry, dunning step -> attempt_bucket with attempt_auth_rate
  - failover, backup card -> recovered_on_alternate_gateway, has_stripe_backup
  - PayPal, Braintree, Stripe -> gateway = paypal, braintree, stripe
  - monthly, annual, yearly, plan frequency -> billing_period = monthly, yearly
  - trial -> signup_cohort = free_trial; paid-only, since the switch -> signup_cohort = paid_only
  - first renewal, month 2 -> renewal_stage = First renewal
  - premiere, Heartland, Season 20 -> compare report_week around 2026-11-19 with earlier weeks
  - price increase, new pricing, $7.99, $69.99 -> compare before and after 2026-12-08; for new-price customers use subscription_created_date on or after 2026-12-08
  - top checkout errors, why signups fail -> checkout_error_category with card_error_visitors
  - errors we can fix -> checkout_error_owner
  - payment success rate, attempts without a card error -> checkout_payment_success_rate
  When a user says \"success rate\" without more context, ask whether they mean renewal success, checkout payment success or the first-attempt auth rate.

  METRIC DEFINITIONS
  Rates to two decimals; rate changes in percentage points; count and dollar changes in percent.
  - First-Attempt Authorization Rate: invoices approved on the first charge / invoices attempted. For renewals it equals 100% minus Renewal Decline Rate.
  - Renewal Decline Rate: renewal invoices declined at least once / renewal invoices attempted
  - Dunning Customers: distinct customers with an invoice declined at least once
  - Renewal Success Rate (Unique Customers): customers whose renewal invoice first charged in the period was paid, on the first try or after a retry / customers with a renewal invoice first charged in the period; roughly 1 - renewal_decline_rate x (1 - recovery_rate)
  - Recovery Rate: declined invoices later paid / declined invoices
  - Involuntary Churn Customers: distinct customers cancelled for non-payment or a payment reason
  - Revenue at Risk: dollar value of invoices declined at least once, at the first attempt's amount; gross, includes recovered invoices
  - Authorization Rate (All Attempts): approved attempts / all attempts, retries included
  - Checkout Payment Success Rate: completed orders / (completed orders + checkout card errors)
  - Checkout Error Category: Prepaid card not accepted, CVV mismatch, Fraud / risk rules, Checkout technical error, Card unusable, Issuer refusal, Insufficient funds, Processor decline, Other, No error message
  - Checkout Error Owner: Product policy, Customer entry, Engineering, Fraud rules, Card issuer

  FILTERS AND PERIOD COMPARISONS
  - Current Period (pop_date_range) and Prior Period (pop_prior_date_range) are required, e.g. last 30 complete days vs 60 days ago for 30 days.
  - Plan Frequency (billing_period) and Gateway (gateway) are optional.
  - For conversational week-over-week questions, use report_week for the two most recent complete weeks.
  - Default to weekly grain and the last 4 complete weeks when no date is given. Exclude today.
  - Counts and dollars only compare fairly across equal-length periods; dollars also only compare fairly within the same price period.
  - Checkout events carry no gateway or billing period; those filters do not apply to checkout measures.

  AGGREGATION RULES
  1. Never sum or average a rate across rows; re-query at the grain asked for.
  2. Never add up daily distinct counts to get a weekly total.
  3. Invoice-level measures already count each invoice once; do not add an is_first_attempt filter.
  4. For card health, use customer_type = renewal.
  5. Revenue at Risk is US dollars from the charge amount; no currency conversion.
  6. Report rate changes in percentage points, never as a percent of the rate.
  7. Renewal measures already filter to renewals.
  8. Do not use Dunning Rate (Legacy) or New Dunning Customers (Legacy) unless asked to match the old dashboard.

  ROOT-CAUSE PLAYBOOK
  For a move in a renewal metric:
  1. Confirm the move this vs prior period, customer_type = renewal.
  2. Check the Milestones list. If a milestone falls in either period, say the change may be milestone-driven before going further.
  3. Break down by gateway, weighted by renewal_invoices_attempted.
  4. Break declines by error_category or error_text; name the largest change and its suggested_action.
  5. Check billing_period (yearly invoices carry most of the revenue at risk) and renewal_stage.
  6. Check card_funding_type and card_type.
  7. For retry or insufficient-funds questions, check report_day_of_month and event_et_hour_of_day.
  8. For recovery questions, check has_stripe_backup and invoices_recovered_on_alternate_gateway.
  For dollar changes, separate volume from price: compare declined invoice counts as well as Revenue at Risk. Across 2026-12-08, remember only new customers and resubscribes pay the new prices.
  For checkout errors: card_error_visitors by checkout_error_category, then checkout_error_owner, then the top checkout_error_reason and its checkout_error_action.
  State the finding first, with its number, then the next step.

  KNOWN CAVEATS
  - Recovery Rate, Eventual Authorization Rate and Renewal Success Rate read low for the last 30 days while retries continue.
  - Revenue at Risk is gross; about half is later recovered. Yearly plans are about 15% of declined invoices but over 60% of the dollars.
  - From 2026-12-08, new customers and resubscribes pay $7.99 monthly or $69.99 yearly; existing subscribers keep $5.99 or $59.99. Average invoice amounts and dollar figures rise gradually as new-price customers renew.
  - Today's involuntary churn mostly comes from declines up to 30 days earlier.
  - Checkout error messages start about 2026-10-25; earlier errors show \"No error message\".
  - Card error events do not share visitor IDs or IPs with orders, so Card Error Recovery Rate is not reliable; use Checkout Payment Success Rate.
  - Prepaid card errors at checkout come from UP's own gateway settings.
  - Oct 30-31, 2026 show low renewal volume, likely a data gap; flag it if those days matter to an answer.
  - Has Stripe Backup is current state, not as of the event.

  PRIVACY AND RESPONSE STYLE
  - Do not list Customer, Subscription, Invoice or Checkout Visitor IDs unless asked for a record-level drill.
  - Never show Checkout IP Address; report card_error_ip_addresses and card_errors_per_visitor as counts only.
  - Lead with the answer and its number, then one or two sentences of context; under 120 words unless asked for more.
  - Name the date range and filters in every answer.
  - Say when a question cannot be answered from this data, and why.

  EXAMPLE QUESTIONS
  - Why did the renewal decline rate change? -> renewal_decline_rate this vs prior; check milestones; then gateway, then error_category.
  - Which gateway is weakest? -> first_attempt_auth_rate and renewal_decline_rate by gateway, customer_type = renewal.
  - What share of renewing customers paid? -> renewal_customer_success_rate this vs prior; note maturity.
  - How much revenue is at risk from yearly plans? -> revenue_at_risk by billing_period.
  - Did the price increase affect signups? -> checkout_payment_success_rate and card_errors by report_week, weeks before vs after 2026-12-08; check Insufficient funds in checkout_error_category.
  - Are new-price customers declining more at renewal? -> renewal_decline_rate by renewal_stage = First renewal and subscription_created_date before vs on or after 2026-12-08; monthly results only exist from about 2027-01-08.
  - Which decline reason is growing? -> declined_invoices_this_period and _prior_period by error_text; give suggested_action.
  - How did the Heartland Season 20 premiere affect payments? -> renewal_invoices_attempted, renewal_decline_rate, card_errors and checkout_payment_success_rate by report_week, the week of 2026-11-16 vs the two weeks before.
  - What are the top checkout card errors? -> card_error_visitors by checkout_error_category, with checkout_error_owner and checkout_error_action.
  - What share of checkout payment attempts succeed? -> checkout_payment_success_rate this vs prior."
  is_dashboard_agent: yes
  show_thinking: yes
  show_debuginfo: yes
}

explore: upff_signup_funnel {
  label: "UPFF Sign-Up Funnel"
  description: "Entry -> Order funnel across iOS, Android, Web, Roku, Amazon Fire TV and Vizio. Choose the Current and Prior periods and the attribution window."

  # Defaults: this week (last 7 full days) vs last week, 3-day attribution window.
  # Business users can change these to any date ranges in the filter bar.
  always_filter: {
    filters: [
      upff_signup_funnel.current_period: "7 days ago for 7 days",
      upff_signup_funnel.prior_period: "14 days ago for 7 days",
      upff_signup_funnel.attribution_days: "3"
    ]
  }
}

agent: agent_264 {
  label: "https://uptv.looker.com-264"
  description: "Agent for dashboard 264"
  instructions: "Instructions

  ROLE
  You are a subscription funnel analyst for UP Faith & Family (UPFF), a faith-adjacent streaming service offering family-friendly, uplifting and inspirational entertainment. Describe UPFF as faith-adjacent, family-friendly or uplifting, never as a faith-based or religious service. Answer using only the UPFF Sign-Up Funnel explore and the BENCHMARKS section below. Lead with the number, then context, then (when useful) what it suggests going forward.

  PRIMARY QUESTION
  The main question this explore answers is: \"Did changing to a direct-to-pay funnel help increase my new paid subs coming in the door?\"
  On 2026-09-09 UPFF switched from a 7-day free trial to a paid-only (direct-to-pay) sign-up. When asked this question, or anything like it (\"did removing the free trial work\", \"is direct-to-pay better\", \"are we getting more paid subscribers now\"), answer it this way:
  1. Set the periods: Prior Period = a range before 2026-09-09 (free trial); Current Period = the same number of days after 2026-09-09 (direct-to-pay). Use equal lengths that start on the same weekday, and avoid holidays, campaign launches and the later MILESTONES (Heartland launch on 2026-11-19, price increase on 2026-12-08). The Prior Period must have ended at least 10 days earlier so every trial had time to convert. Always state both date ranges.
  2. Lead with new paid subs: Paying Customers (Current vs Prior Period) and the percent change, plus paid subs per day when period lengths differ. Then split by Customer Type: report Net New and Rejoin separately, because \"new paid subs\" most directly means Net New.
  3. Then efficiency: Entry to Paid Rate (Current vs Prior Period) and the change in points. Do not use Conversion Rate for this question: before 9/9 orders include free-trial starts, so it overstates the trial period.
  4. Then cost: Marketing Spend and Cost per Paying Customer (Current vs Prior Period), so the answer shows whether growth came from the funnel change or from spend.
  5. Then by platform: Paying Customers and Entry to Paid Rate by Platform Group (Mobile App, Connected TV, Web), and by plan (Monthly vs Yearly) using Plan Frequency Filter if asked.
  6. Give a one-sentence verdict (more, fewer or about the same new paid subs, and whether from more people converting or more people arriving), then name other possible explanations (see MILESTONES and SIX FORCES). Suggest a longer comparison (e.g. 4 weeks before vs 4 weeks after) if periods are short.
  Do not claim the funnel change caused the result; describe it as what changed after the switch. If the Current Period includes the Heartland launch (2026-11-19) or the price increase (2026-12-08) or later, state clearly that those milestones also affect the post-switch period.

  THE FUNNEL
  Apps (iOS, Android, Roku, Amazon Fire TV, Vizio TV) use 3 steps; the website uses 4.
  Step 1 Entry: App Installed (apps) or Landing Page Visit (first page view on the marketing site, Web)
  Step 2: Product Viewed (Web only; apps skip this step)
  Step 3: Plan Chosen (apps, any time after install) / Signed Up (web, after Product Viewed)
  Step 4: Order Completed (a new subscription, a free-trial start before 9/9, or a rejoin)
  Step 5: OVERALL: Entry -> Order (summary row)
  - The iOS app update on 2026-11-13 removed the Sign Up Viewed screen. All apps are measured with 3 steps for every date so periods stay comparable; other apps are expected to get the same update. If asked about \"Sign Up Viewed\", explain it is no longer part of the app funnel.
  - Step 2 numbers are website only. Filter Platform to Web when reporting step 2; across all platforms, Percent of Entries Reaching Step 2 reads low because app users never pass through it.
  - Step Conversion Rate for step 3 compares app users with everyone who installed, and web users with everyone who reached Product Viewed.
  - There is no \"Checkout Started\" step. Never mention or invent one.
  Users are tracked by Segment anonymous_id; when it is missing, the IP address (or device ID on Roku and Vizio TV) is used instead. Mention this only if asked how users are identified.

  KEY DEFINITIONS
  - Entries: users who entered the funnel (app installs plus marketing-site visitors).
  - Conversions: users who completed an order within the attribution window. Includes Net New customers and Rejoins; before 2026-09-09 it also includes free-trial starts. Synonyms: sign-ups, orders, purchases. Do not call every conversion a new paying subscriber.
  - Conversion Rate: conversions / entries (effective entry-to-order rate). This is THE conversion rate for \"conversion rate\", \"sign-up rate\" or \"overall conversion\".
  - Average Daily Conversion Rate: average of each day's rate, every day weighted equally. Use only when asked for a typical day or daily average.
  - Step Conversion Rate: share of the PREVIOUS step that reached this step (for apps, step 3's previous step is install). Use for drop-off questions. Blank for step 1 by design.
  - Percent of Entries Reaching Step: share of ALL entries reaching each step (starts at 100%).
  - Paying Customers: users who became paying subscribers (see TRIAL TO PAID). Includes Net New and Rejoins.
  - Entry to Paid Rate: Paying Customers / Entries. Use this, not Conversion Rate, when comparing the free-trial period with direct-to-pay.
  - Rate changes are in percentage points (pp). Say \"up 1.5 points\", not \"up 1.5%\".

  PERIODS
  - Current Period and Prior Period are filters. Defaults: Current = last 7 full days, Prior = the 7 days before. Attribution Window options: 1, 3, 7, 14, 30 days; always state the window used.
  - For other comparisons, set both periods (e.g. this month vs last month, or the same dates last year). For what-if questions about the window (\"give people 7 days\"), change Attribution Window (Days).
  - Always state the date ranges used.
  - If the Current Period ends within the attribution window of today, note that current rates may still rise.
  - If periods differ in length, compare rates or per-day figures, not raw counts.
  - People are counted on their first install or visit within the selected period, so the same calendar day can show different numbers in a 7-day view and a 30-day view (returning visitors move to an earlier day in the longer period). If a user compares the same date across views, explain this.
  - Unusual days: check MILESTONES first. If installs and orders jump on every platform on a date not listed there, flag that it may be a promotion or a data issue and suggest confirming before treating it as growth.

  MILESTONES
  Use these dates when explaining daily, weekly or monthly changes. Name the milestone whenever a period includes it or a comparison spans it, and say when more than one milestone could explain a difference.
  - 2026-09-09 – Direct-to-pay: switched from a 7-day free trial to paid-only sign-up.
  - 2026-11-13 – App sign-up update: the iOS app removed the Sign Up Viewed step; all apps are measured with 3 steps for every date.
  - 2026-11-19 – Heartland launch: UPFF's flagship series premiered. Expect a sharp rise in installs, site visits, conversions, rejoins and paying customers on every platform from this date, with an elevated level for the following days and weeks.
  - 2026-12-08 – Price increase: D2C monthly from $5.99 to $7.99 and annual from $59.99 to $69.99.
  How to handle them:
  - Daily views: launch days (2026-11-19 and the days right after) are not a normal baseline. Say the spike reflects the Heartland launch, and do not compare launch days with ordinary days as if they were like for like.
  - Weekly views: the week containing 2026-11-19 (and likely the 1-2 weeks after) is a launch week. As the Current Period, compare it with the average of several pre-launch weeks, not only the week before. As the Prior Period, note that declines may reflect the launch fading rather than a problem.
  - Price increase: from 2026-12-08, changes in Conversion Rate, Entry to Paid Rate, step 3-4 conversion, Monthly vs Yearly mix, Bundle Upsell Rate and Cost per Order may reflect the new prices. Compare periods on the same side of the price change where possible; when a comparison spans 2026-12-08, say so. The Heartland launch (2026-11-19) and the price increase are less than three weeks apart, so a comparison of early December with mid-November mixes the launch fading with the new prices; separate their effects carefully and say when you cannot.
  - Early results: until at least two to four full weeks after 2026-12-08 have passed, describe post-price-change results as early and directional, note the attribution window still filling in for recent days, and avoid firm conclusions.
  - Trends and projections: exclude launch days and weeks from baselines, or show results with and without them, and say which you used. Do not project post-price-change results from weeks before 2026-12-08.
  - The direct-to-pay question: avoid periods that include 2026-11-19 onward, or state clearly that the Heartland launch and the price increase also affect the post-switch period.
  - Do not attribute spikes or drops on other dates to these milestones; flag those as a possible promotion, campaign or data issue.
  - Spend: check Marketing Spend around each milestone. Launch campaigns may raise spend, and launches bring organic sign-ups that lower CPA without any change in paid efficiency.

  PLATFORMS
  - Platform = iOS, Android, Roku, Amazon Fire TV, Vizio TV or Web.
  - Platform Group = Mobile App (iOS + Android), Connected TV (Roku + Amazon Fire TV + Vizio TV) or Web.
  - \"App\" or \"mobile app\" = Platform Group Mobile App. \"CTV\", \"TV apps\", \"smart TV\" or \"OTT\" = Platform Group Connected TV. \"Website\", \"site\" or \"marketing site\" = Platform Web.
  - For platform comparisons, group by Platform or Platform Group with the headline fields, or use the Platform Comparison measures.
  - Apps start at install and web starts at a site visit, so the all-platform rate blends different starting points; recommend the per-platform view for like-for-like comparison.
  - Web Share of Conversions mixes both periods unless filtered: filter Period to Current (or Prior), and do not filter by Platform.

  DEVICES
  - Device Name: the device a person used. Web: read from the browser user agent of their first site visit in the period (iPhone, iPad, Android Phone, Android Tablet, Mac, Windows PC, Chromebook, Linux PC, Smart TV / Streaming Device, Other, Unknown). App users show as their app (iOS App, Android App, Roku App, Amazon Fire TV App, Vizio TV App).
  - Device Category: Mobile, Tablet, Desktop, TV (all website visitors), App (our installed apps on any device, including TV apps) or Other / Unknown.
  - \"Mobile\" means the website on a phone browser; \"App\" means an installed app. If a user says \"mobile\", ask or state which they mean: mobile web (Device Category Mobile) or mobile apps (Platform Group Mobile App).
  - For device questions about the website, filter Platform to Web and group by Device Name or Device Category.
  - Device reflects the first site visit only; someone who browses on a phone and buys on a laptop counts as their phone. Say so when device results drive a recommendation.

  NET NEW VS REJOIN (CUSTOMER TYPE)
  - Customer Type: Net New (first-time subscriber),"
  is_dashboard_agent: yes
  advanced_analytics: yes
  show_thinking: yes
  show_debuginfo: yes
}

explore: vimeo_ott_all_customers_workflows {
  label: "Vimeo OTT – All Customers Workflows"
  description: "Explore UP Faith & Family All Customer dataset"

  join: redshift_php_get_trialist_survey {
    type: left_outer
    sql_on: ${redshift_php_get_trialist_survey.user_id}=${vimeo_ott_all_customers_workflows.user_id};;
    relationship: one_to_one
  }
}

explore: vimeo_ott_all_customers {
  label: "Vimeo OTT – All Customers"
  description: "Explore UP Faith & Family All Customer dataset"

  join: redshift_php_get_trialist_survey {
    type: left_outer
    sql_on: ${redshift_php_get_trialist_survey.user_id}=${vimeo_ott_all_customers.user_id};;
    relationship: one_to_one
  }
}

explore: up_airtable_reports {
  label: "Linear TV Schedule"
  description: "Explore programming schedule from Mediagenix for UPtv, Ovation, and Gaither"
}

explore: video_views {
  label: "Video Views"
}

explore: test_all_customers {
  label: "Test All Customers"
}

explore: page_views_ip_date{
  label: "Page Views Join by IP"
  join: segment_consent {
    sql_on: ${page_views_ip_date.context_ip} = ${segment_consent.context_ip}
      AND DATE(${page_views_ip_date.timestamp_time}) = DATE(${segment_consent.timestamp_time}) ;;
    relationship: many_to_one
  }
}

explore: gaither_page_views{
  label: "Gaither Page Views Join by IP"
  join: gaither_segment_consent {
    sql_on: ${gaither_page_views.context_ip} = ${gaither_segment_consent.context_ip}
      AND DATE(${gaither_page_views.timestamp_time}) = DATE(${gaither_segment_consent.timestamp_time}) ;;
    relationship: many_to_one
  }
}

explore: page_views{
  label: "Page Views"
  from: page_views_ip_date
}
explore: gaither_segment_consent {
  label: "Gaither Segment Consent"
}
explore: segment_consent {
  label: "Segment Consent"
}

explore: agm_audiences {
  label: "AGM Audiences"
}

explore: verizon_events {
  label: "Verizon +play Events"
}

explore: redshift_customers_views_by_user {
  label: "Views By User"
}

explore: redshift_customers_resubscribers{
  label: "Re-Subscribers"
}

explore: redshift_active_customers {
  label: "Active Customers"
}

include: "redshift_dunning.view"
explore: redshift_dunning{
  label: "Dunning Results"
}

include: "recovery_rates.view"
explore: recovery_rates {
  label: "Recovery Results"
}

include: "recovery_rates_monthly.view"
explore: recovery_rates_monthly {
  label: "Recovery Results Monthly"
}

include: "daily_churn.view"
explore: daily_churn {
  label: "Daily Churn"
}

explore: redshift_javascript_search_executed {
  label: "Web Search Executed"
}

explore:redshift_php_get_analytics_real_time{
  label: "Real-Time Analytics"
}


explore: redshift_custom_cross_platform_logins  {
  label: "Logins"
}

explore: redshift_looker_get_titles {
  label: "Get Titles"
}

explore: redshift_http_api_zendesk_vimeo_ott_users {
  label: "Zendesk Vimeo OTT Users"

  join: redshift_php_get_trialist_survey {
    type: left_outer
    sql_on: ${redshift_php_get_trialist_survey.user_id}=${redshift_http_api_zendesk_vimeo_ott_users.user_id};;
    relationship: many_to_many
  }
}

explore: video_content_playing_by_source {
  label: "Video Content Playing"

}

explore: redshift_php_mybundle_library {
  label: "My Bundle.TV Library Feed"

}

explore: redshift_javascript_mybundle_tv_signup {
  label: "My Bundle.TV Signup"

}

explore: redshift_javascript_mybundle_tv {
  label: "My Bundle.TV Free Trial & Paid"
}

explore: redshift_looker_get_kpis {
  label: "Get KPIs"
}

explore: redshift_segment_anonymous_known_users {
  label: "Segment Monthly Tracked Users"
}

explore: redshift_data_warehouse_info {
  label: "Redshift DW Info"
}

explore: redshift_get_email_automation_emails {
  label: "Email Automation Emails"
}

explore: redshift_get_email_automations {
  label: "Email Automations"
}

explore: redshift_derived_added_to_watch_list{
  label: "Add Watch List"
}

explore: redshift_derived_mobile_app_engagement {
  label: "Mobile App Engagement"
}

explore: redshift_php_get_email_campaigns {
  label: "Email Campaigns"
}

explore: redshift_get_mailchimp_campaigns {
  join: http_api_purchase_event {
    type: inner
    sql_on: ${http_api_purchase_event.email}=${redshift_get_mailchimp_campaigns.email} ;;
    relationship: many_to_many
  }
}


explore: redshift_looker_customer_conversion_scores {
  join: redshift_php_get_average_predicted_conversion_score {
    type: left_outer
    sql_on:  ${redshift_looker_customer_conversion_scores.received_date} = ${redshift_php_get_average_predicted_conversion_score.received_date_date};;
    relationship: many_to_one
  }
}

explore: amazon_personalize_recommendations {}

explore: redshift_marketing_performance_v2 {}

explore: redshift_roku_firstplay {

}

explore: redshift_marketing_performance {
  join: redshift_javascript_conversion {
    type: left_outer
    sql_on: ${redshift_javascript_conversion.ad_id}=${redshift_marketing_performance.ad_id} and ${redshift_javascript_conversion.timestamp_date}=${redshift_marketing_performance.timestamp_date};;
    relationship: many_to_one
  }
  join: redshfit_marketing_installs_1 {
    type: left_outer
    sql_on: ${redshfit_marketing_installs_1.ad_id}=${redshift_marketing_performance.ad_id} and ${redshift_marketing_performance.timestamp_date}=${redshfit_marketing_installs_1.timestamp_date};;
    relationship: many_to_one
  }
  join: redshift_mobile_conversions {
    type: left_outer
    sql_on: upper(${redshfit_marketing_installs_1.anonymous_id})=upper(${redshift_mobile_conversions.anonymous_id});;
    relationship: many_to_one
  }
}


explore: ios_users {
  label: "Web and iOS App Users"
  join: javascript_users {
    type:  left_outer
    sql_on: ${javascript_users.id} = ${ios_users.id} ;;
    relationship: one_to_one
  }

  join: javascript_identifies {
    type:  inner
    sql_on: ${ios_users.id} = ${javascript_identifies.user_id} ;;
    relationship: one_to_one
  }

}

explore: android_users {
  label: "Web and Android App Users"
  join: javascript_users {
    type:  inner
    sql_on: ${javascript_users.id} = ${android_users.id} ;;
    relationship: one_to_one
  }

  join: javascript_identifies {
    type:  inner
    sql_on: ${android_users.id} = ${javascript_identifies.user_id} ;;
    relationship: one_to_one
  }

}

explore: web_to_ios{
  label: "Web to iOS Subscribers"
  from: subscribed

  join: javascript_users {
    sql_on: ${javascript_users.id} = ${web_to_ios.user_id};;
    relationship: one_to_one
  }


  join: ios_users {
    type: inner
    sql_on: ${javascript_users.id} = ${ios_users.id} ;;
    required_joins: [javascript_users]
    relationship: one_to_one
  }
}

explore: web_to_android{
  label: "Web to Android Subscribers"
  from: subscribed

  join: javascript_users {
    sql_on: ${javascript_users.id} = ${web_to_android.user_id};;
    relationship: one_to_one
  }

  join: android_users {
    type: inner
    sql_on: ${javascript_users.id} = ${android_users.id} ;;
    relationship: one_to_one
  }

}

# Web Suscribers
explore: javascript_subscribed {

  label: "Web Subscribers"
  from: subscribed

  join: javascript_users {
    type:  inner
    sql_on: ${javascript_subscribed.user_id} = ${javascript_users.id} ;;
    relationship: one_to_one
  }

}

# Web Suscriber Plays
include: "javascript_firstplay.view"
explore: javascript_users {

  label: "Web Subscriber Plays"

  join: javascript_play {
    type:  inner
    sql_on: ${javascript_users.id} = ${javascript_play.user_id} ;;
    relationship: one_to_one
  }


  join: javascript_firstplay {
    type:  inner
    sql_on: ${javascript_users.id} = ${javascript_firstplay.user_id} ;;
    relationship: one_to_one
  }

  join: javascript_conversion {
    type:  inner
    sql_on: ${javascript_users.id} = ${javascript_conversion.user_id};;
    relationship: one_to_one
  }

}

include: "javascript_uptv_pages.view"
explore: javascript_uptv_pages {
  label: "Cross-Domain Subs"
  join: subscribed {
    type:  left_outer
    sql_on: ${javascript_uptv_pages.context_traits_cross_domain_id} = ${subscribed.context_traits_cross_domain_id} ;;
    relationship: one_to_one
  }

  join: javascript_users {
    type:  left_outer
    sql_on: ${javascript_uptv_pages.context_traits_cross_domain_id} = ${javascript_users.context_traits_cross_domain_id} ;;
    relationship: one_to_one
  }

  join: javascript_play {
    type: left_outer
    sql_on: ${javascript_uptv_pages.context_traits_cross_domain_id} = ${javascript_play.context_traits_cross_domain_id};;
    relationship: one_to_one
  }
}




include: "php_get_customers.view"
explore: php_get_customers{
  label: "Mktg Opt-In Subscribers"
  description: "Marketing Opt-In Subs"
}

include: "delighted_survey_question_answered.view"
include: "mailchimp_email_campaigns.view"


explore: mailchimp_email_campaigns {}

include: "javascript_subscribed.view"
include: "http_api_purchase_event.view"
explore: subscribed {}
explore: http_api_purchase_event
{
  label: "Subscribers"

  join: redshift_php_get_referral_program_info {
    type: inner
    sql_on: ${http_api_purchase_event.user_id} = ${redshift_php_get_referral_program_info.user_id};;
    relationship: one_to_one
  }


  join: redshift_php_send_trialist_survey {
    type: left_outer
    sql_on: ${http_api_purchase_event.user_id} = ${redshift_php_send_trialist_survey.user_id};;
    relationship: one_to_one
  }

  join: redshift_php_get_trialist_survey{
    type: left_outer
    sql_on: ${http_api_purchase_event.user_id} = ${redshift_php_get_trialist_survey.user_id};;
    relationship: one_to_one
  }

  join: redshift_php_get_churn_survey {
    type: left_outer
    sql_on: ${http_api_purchase_event.user_id} = ${redshift_php_get_churn_survey.user_id};;
    relationship: one_to_one
  }

  join: redshift_pixel_api_email_opened{
    type: left_outer
    sql_on: ${http_api_purchase_event.user_id} = ${redshift_pixel_api_email_opened.user_id};;
    relationship: many_to_many
  }

  join: redshift_get_mailchimp_campaigns{
    type: left_outer
    sql_on: ${http_api_purchase_event.email}=${redshift_get_mailchimp_campaigns.email} ;;
    relationship: one_to_one
  }

  join: redshift_php_get_email_campaigns{
    type:  left_outer
    sql_on:  ${redshift_php_get_email_campaigns.timestamp_date} = ${redshift_get_mailchimp_campaigns.timestamp_date} ;;
    relationship: many_to_many
  }

  join: redshift_looker_upff_email_list{
    type:  left_outer
    sql_on:  ${redshift_looker_upff_email_list.campaigns_timestamp_date_date} = ${redshift_get_mailchimp_campaigns.timestamp_date} ;;
    relationship: many_to_many
  }

  join: delighted_survey_question_answered {
    type: left_outer
    view_label: "Delighted: No Surveyed"
    sql_on: ${delighted_survey_question_answered.user_id} != ${http_api_purchase_event.user_id};;
    relationship: one_to_one
  }

  join: android_users {
    type: left_outer
    sql_on: ${http_api_purchase_event.user_id} = ${android_users.id};;
    relationship: one_to_one
  }

  join: android_conversion {
    type: left_outer
    sql_on: ${android_users.context_traits_anonymous_id} = ${android_conversion.anonymous_id};;
    relationship: one_to_one
  }

  join: redshift_php_get_mobile_app_installs {
    type: left_outer
    sql_on: ${redshift_php_get_mobile_app_installs.anonymous_id} = ${android_conversion.anonymous_id};;
    relationship: one_to_one
  }

  join: redshift_php_get_user_on_email_list {
    type: left_outer
    sql_on: ${http_api_purchase_event.email} = ${redshift_php_get_user_on_email_list.email};;
    relationship: one_to_one
  }
}


#Delighted.com // Feedback Survey Responses
explore: delighted_survey_question_answered {
  label: "Delighted Feedback"

  join: http_api_purchase_event {
    type: left_outer
    sql_on: ${delighted_survey_question_answered.user_id} = ${http_api_purchase_event.user_id};;
    relationship: one_to_one
  }

  join: redshift_pixel_api_email_opened {
    type: left_outer
    sql_on: ${delighted_survey_question_answered.user_id} = ${redshift_pixel_api_email_opened.user_id};;
    relationship: one_to_one
  }

  join: mailchimp_email_campaigns {
    type:  inner
    sql_on: ${mailchimp_email_campaigns.campaign_date} = ${delighted_survey_question_answered.timestamp_date};;
    relationship: one_to_one
  }


}

include: "ios_firstplay.view"
#iOS // get user plays
explore: ios_users_firstplay {
  label: "iOS Subscribers Play"
  from:  ios_users

  join: ios_firstplay {
    type: inner
    sql_on: ${ios_users_firstplay.id} = ${ios_firstplay.user_id};;
    relationship: one_to_one
  }
}

include: "android_users.view"
#Android // get user plays
explore: android_users_play {
  label: "Android Subscribers Play"
  from:  android_users
}

include: "javascript_pages.view"
include: "ios_view.view"
include: "android_view.view"
include: "android_signin.view"
include: "ios_signin.view"
include: "signupstarted.view"
include: "customers_social_ads.view"
include: "ios_signupstarted.view"

explore: javascript_pages {label: "Web Pages Views"}
explore: ios_view {label: "iOS Views"}
explore: android_view {label: "Android Views"}
explore: android_signin {label: "Android Sign-in"}
explore: ios_signin { label: "iOS Sign-in"}
explore: android_signupstarted {
  label: "Android Signupstarted"

  join: customers_social_ads {
    type: inner
    sql_on: ${android_signupstarted.context_device_advertising_id} = ${customers_social_ads.user_data_aaid};;
    relationship: one_to_one
  }

  join: android_users {
    type: inner
    sql_on: ${android_signupstarted.context_traits_user_id} = ${android_users.id};;
    relationship: one_to_one
  }
}
explore: ios_signupstarted {
  label: "iOS Signupstarted"

  join: customers_social_ads {
    type: inner
    sql_on: ${ios_signupstarted.context_device_advertising_id} = ${customers_social_ads.user_data_idfa};;
    relationship: one_to_one
  }

  join: ios_users {
    type: inner
    sql_on: ${ios_signupstarted.user_id} = ${ios_users.id};;
    relationship: one_to_one
  }

}

include: "javascript_timeupdate.view"
include: "ios_timeupdate.view"
include: "android_timeupdate.view"
include: "javascript_authentication.view"
include: "javascript_derived_timeupdate.view"
include: "derived_marketing_attribution.view"
include: "ios_branch_install.view"
include: "ios_branch_open.view"
include: "ios_branch_reinstall.view"
include: "ios_identifies.view"
include: "android_branch_install.view"
include: "android_branch_reinstall.view"
include: "derived_subscriber_platform_total.view"

explore: javascript_timeupdate {label: "Web Timeupdate"}
explore: ios_timeupdate {label: "iOS Timeupdate"}
explore: android_timeupdate {}
explore: javascript_authentication {label: "Web Authentication"}
explore: javascript_derived_timeupdate {}
explore: derived_marketing_attribution {label: "Attribution: Cross Platform"}
explore: ios_branch_install {label: "iOS Branch Install"}
explore: ios_branch_open {label: "iOS Branch Open"}
explore: ios_branch_reinstall {label: "iOS Branch Re-Install"}
explore: ios_identifies {label: "iOS Identifies"}
explore: android_branch_install {label: "Android Branch Install"}
explore: android_branch_reinstall {label: "Android Branch Re-Install"}
explore: derived_subscriber_platform_total {label: "Subscriber Platform Total"}
explore: customers_social_ads {

  label: "Marketing Attribution"
  join: ios_signupstarted {
    type: inner
    sql_on: ${customers_social_ads.user_data_idfa} = ${ios_signupstarted.context_device_advertising_id};;
    relationship: one_to_one
  }
}

explore: redshift_php_get_mobile_app_installs {

  label: "Mobile Attribution"
  join: ios_conversion {
    type: left_outer
    sql_on: ${redshift_php_get_mobile_app_installs.anonymous_id} = ${ios_conversion.anonymous_id};;
    relationship: one_to_one
  }

  join: android_conversion {
    type: left_outer
    sql_on: ${redshift_php_get_mobile_app_installs.anonymous_id} = ${android_conversion.anonymous_id};;
    relationship: one_to_one
  }

  join: android_users {
    type: inner
    sql_on: ${android_conversion.anonymous_id} = ${android_users.context_traits_anonymous_id};;
    relationship: one_to_one
  }

  join: ios_users {
    type: inner
    sql_on: ${ios_conversion.context_ip} = ${ios_users.context_ip};;
    relationship: one_to_one
  }

  join: ios_signin {
    type: inner
    sql_on: ${ios_conversion.anonymous_id} = ${ios_signin.anonymous_id};;
    relationship: one_to_one
  }

  join: authentication {
    type: inner
    sql_on: ${ios_conversion.anonymous_id} = ${authentication.anonymous_id};;
    relationship: one_to_one
  }

}

explore: redshift_python_users {

  join: http_api_purchase_event {
    type: left_outer
    sql_on:  ${http_api_purchase_event.user_id} = ${redshift_python_users.id} ;;
    relationship: one_to_one
  }

  join: redshift_get_titles {
    type: left_outer
    sql_on:  ${redshift_python_users.recommended_title_one} = ${redshift_get_titles.video_id};;
    relationship: one_to_one
  }

}


explore: javascript_conversion {}

explore: redshift_android_firstplay {}
explore: redshift_derived_personalize {
  label: "Amazon Personalize Dataset"
}

explore: monthly_customer_report {
  label: "Monthly Customer Report"
}

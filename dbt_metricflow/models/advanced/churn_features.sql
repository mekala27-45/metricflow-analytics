-- Churn prediction feature table.
-- Features use only data up to a cutoff date, churn_lookback_days before
-- the as-of date. The label says whether the user had no events in the
-- window after the cutoff. Keeping the two apart stops the model from
-- reading the label out of its own features.
{% set window = var('churn_lookback_days') %}
with params as (
    select {{ as_of_date() }} - {{ window }} as cutoff_date
),
users as (
    select u.user_id, u.signup_date
    from {{ ref('stg_users') }} u, params p
    where u.signup_date <= p.cutoff_date - 14
),
events_before as (
    select e.*
    from {{ ref('stg_events') }} e, params p
    where e.event_date <= p.cutoff_date
),
activity as (
    select user_id,
        max(event_date) as last_active_date,
        count(*) as total_events,
        count(distinct event_date) as total_active_days,
        count(distinct date_trunc('week', event_date)) as active_weeks
    from events_before group by 1
),
events_recent as (
    select e.user_id,
        count(*) as events_last_14d,
        count(distinct e.event_type) as unique_events_14d,
        count(case when e.event_type = 'support_ticket_opened' then 1 end) as support_tickets_14d
    from events_before e, params p
    where e.event_date > p.cutoff_date - 14
    group by 1
),
sessions_recent as (
    select s.user_id, count(*) as sessions_last_30d
    from {{ ref('stg_sessions') }} s, params p
    where s.session_date > p.cutoff_date - 30 and s.session_date <= p.cutoff_date
    group by 1
),
sub_history as (
    select s.user_id, count(*) as subscription_changes,
        count(case when s.change_type = 'downgrade' then 1 end) as downgrades
    from {{ ref('stg_subscriptions') }} s, params p
    where s.started_at <= p.cutoff_date
    group by 1
),
active_after as (
    select distinct e.user_id
    from {{ ref('stg_events') }} e, params p
    where e.event_date > p.cutoff_date and e.event_date <= {{ as_of_date() }}
)
select
    u.user_id,
    p.cutoff_date,
    p.cutoff_date - coalesce(a.last_active_date, u.signup_date) as days_inactive,
    coalesce(a.total_events, 0) as total_events,
    coalesce(a.total_active_days, 0) as total_active_days,
    coalesce(a.active_weeks, 0) as active_weeks,
    coalesce(sr.sessions_last_30d, 0) as sessions_last_30d,
    coalesce(e.events_last_14d, 0) as events_last_14d,
    coalesce(e.unique_events_14d, 0) as unique_events_14d,
    coalesce(e.support_tickets_14d, 0) as support_tickets_14d,
    coalesce(s.subscription_changes, 0) as subscription_changes,
    coalesce(s.downgrades, 0) as downgrades,
    case when aa.user_id is null then 1 else 0 end as is_churned
from users u
cross join params p
left join activity a on u.user_id = a.user_id
left join events_recent e on u.user_id = e.user_id
left join sessions_recent sr on u.user_id = sr.user_id
left join sub_history s on u.user_id = s.user_id
left join active_after aa on u.user_id = aa.user_id
-- Only users still active in the month before the cutoff can churn in the next one.
where a.last_active_date > p.cutoff_date - {{ window }}

-- Customer LTV feature table.
-- The target is revenue in a user's first 365 days. Features come only from
-- the first 30 days, so the model predicts a year of value from what is known
-- a month after signup. Users who signed up less than a year before the
-- as-of date are left out, since their first year is not over.
with users as (
    select user_id, signup_date, acquisition_channel, company_size, industry
    from {{ ref('stg_users') }}
    where signup_date <= {{ as_of_date() }} - 365
),
first_30_events as (
    select e.user_id,
        count(distinct e.event_date) as active_days_first_30,
        count(*) as events_first_30,
        count(distinct e.event_type) as unique_features_first_30
    from {{ ref('stg_events') }} e
    join users u on e.user_id = u.user_id
    where e.event_date < u.signup_date + 30
    group by 1
),
first_30_sessions as (
    select s.user_id,
        avg(s.duration_seconds) as avg_session_seconds,
        count(*) as sessions_first_30
    from {{ ref('stg_sessions') }} s
    join users u on s.user_id = u.user_id
    where s.session_date < u.signup_date + 30
    group by 1
),
first_year_revenue as (
    select p.user_id, sum(p.amount) as revenue_first_365
    from {{ ref('stg_payments') }} p
    join users u on p.user_id = u.user_id
    where p.payment_status = 'succeeded'
      and p.payment_date < u.signup_date + 365
    group by 1
)
select
    u.user_id, u.signup_date, u.acquisition_channel, u.company_size, u.industry,
    coalesce(a.active_days_first_30, 0) as active_days_first_30,
    coalesce(a.events_first_30, 0) as events_first_30,
    coalesce(a.unique_features_first_30, 0) as unique_features_first_30,
    coalesce(s.avg_session_seconds, 0) as avg_session_seconds,
    coalesce(s.sessions_first_30, 0) as sessions_first_30,
    coalesce(r.revenue_first_365, 0) as revenue_first_365
from users u
left join first_30_events a on u.user_id = a.user_id
left join first_30_sessions s on u.user_id = s.user_id
left join first_year_revenue r on u.user_id = r.user_id

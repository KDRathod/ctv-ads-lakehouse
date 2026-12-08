-- Grain: one row per day. The headline numbers for the dashboard and the chat.
with slots as (
    select
        event_date,
        count(*)                                     as avails,
        sum(case when filled then 1 else 0 end)      as impressions,
        sum(revenue_usd)                             as revenue_usd
    from {{ ref('fct_ad_slots') }}
    group by event_date
),

sessions as (
    select event_date, count(*) as sessions, count(distinct viewer_id) as active_viewers
    from {{ ref('fct_watch_sessions') }}
    group by event_date
),

conversions as (
    select
        event_date,
        count(*)                                           as conversions,
        sum(case when is_attributed then 1 else 0 end)     as attributed_conversions,
        sum(order_value_usd)                               as order_value_usd
    from {{ ref('fct_conversions') }}
    group by event_date
)

select
    s.event_date,
    se.sessions,
    se.active_viewers,
    s.avails,
    s.impressions,
    round(1.0 * s.impressions / s.avails, 4)                 as fill_rate,
    round(s.revenue_usd, 2)                                  as revenue_usd,
    round(1000.0 * s.revenue_usd / nullif(s.impressions, 0), 2) as ecpm_usd,
    coalesce(c.conversions, 0)                               as conversions,
    coalesce(c.attributed_conversions, 0)                    as attributed_conversions,
    round(coalesce(c.order_value_usd, 0), 2)                 as order_value_usd
from slots s
join sessions se on se.event_date = s.event_date
left join conversions c on c.event_date = s.event_date
-- Grain: one row per day x genre x daypart. Feeds the inventory forecast.
select
    event_date,
    genre,
    daypart,
    count(*)                                              as avails,
    sum(case when filled then 1 else 0 end)               as impressions,
    round(avg(case when filled then 1.0 else 0.0 end), 4) as fill_rate,
    round(sum(revenue_usd), 2)                            as revenue_usd
from {{ ref('fct_ad_slots') }}
group by event_date, genre, daypart
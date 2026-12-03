-- The daily rollup must account for every ad slot and every impression, no more, no less.
with fact as (
    select count(*) as avails, sum(case when filled then 1 else 0 end) as impressions
    from {{ ref('fct_ad_slots') }}
),
agg as (
    select sum(avails) as avails, sum(impressions) as impressions
    from {{ ref('agg_daily_inventory') }}
)
select fact.avails, agg.avails, fact.impressions, agg.impressions
from fact cross join agg
where fact.avails <> agg.avails or fact.impressions <> agg.impressions
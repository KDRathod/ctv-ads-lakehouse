-- Grain: one row per campaign. How each advertiser's campaign delivered and converted.
with delivery as (
    select
        campaign_id,
        count(*)                              as impressions,
        count(distinct viewer_id)             as reach,
        sum(revenue_usd)                      as revenue_usd,
        min(event_date)                       as first_impression_date,
        max(event_date)                       as last_impression_date
    from {{ ref('fct_ad_slots') }}
    where filled
    group by campaign_id
),

results as (
    select
        campaign_id,
        count(*)                                                         as attributed_conversions,
        sum(order_value_usd)                                             as attributed_order_value_usd
    from {{ ref('fct_conversions') }}
    where is_attributed
    group by campaign_id
)

select
    c.campaign_id,
    c.advertiser,
    c.industry,
    c.target_genres,
    c.base_cpm_usd,
    d.impressions,
    d.reach,
    round(1.0 * d.impressions / d.reach, 2)                              as avg_frequency,
    round(d.revenue_usd, 2)                                              as revenue_usd,
    coalesce(r.attributed_conversions, 0)                                as attributed_conversions,
    round(coalesce(r.attributed_order_value_usd, 0), 2)                  as attributed_order_value_usd,
    round(coalesce(r.attributed_order_value_usd, 0) / d.revenue_usd, 2)  as roas,
    d.first_impression_date,
    d.last_impression_date
from {{ source('raw', 'campaigns') }} c
join delivery d on d.campaign_id = c.campaign_id
left join results r on r.campaign_id = c.campaign_id
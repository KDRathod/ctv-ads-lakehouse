-- Grain: one row per conversion, with last-touch attribution:
-- the most recent impression of the SAME campaign to the SAME viewer
-- that happened BEFORE the purchase. No such impression = not attributed.
with impressions as (
    select viewer_id, campaign_id, slot_id, slot_time
    from {{ ref('stg_ad_slots') }}
    where filled
),

matched as (
    select
        c.conversion_id,
        i.slot_id,
        i.slot_time,
        row_number() over (partition by c.conversion_id order by i.slot_time desc) as touch_rank
    from {{ ref('stg_conversions') }} c
    join impressions i
      on i.viewer_id = c.viewer_id
     and i.campaign_id = c.campaign_id
     and i.slot_time <= c.converted_at
)

select
    c.conversion_id,
    c.viewer_id,
    c.campaign_id,
    c.converted_at,
    c.order_value_usd,
    m.slot_id                                            as last_touch_slot_id,
    m.slot_time                                          as last_touch_at,
    date_diff('minute', m.slot_time, c.converted_at)     as minutes_to_convert,
    m.slot_id is not null                                as is_attributed,
    c.event_date
from {{ ref('stg_conversions') }} c
left join matched m on m.conversion_id = c.conversion_id and m.touch_rank = 1
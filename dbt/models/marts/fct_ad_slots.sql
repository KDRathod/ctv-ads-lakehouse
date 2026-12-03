-- Grain: one row per ad slot. An impression = a filled slot.
select
    s.slot_id,
    s.session_id,
    s.viewer_id,
    s.campaign_id,
    s.genre,
    s.daypart,
    s.break_type,
    s.slot_time,
    s.filled,
    s.revenue_usd,
    s.event_date
from {{ ref('stg_ad_slots') }} s
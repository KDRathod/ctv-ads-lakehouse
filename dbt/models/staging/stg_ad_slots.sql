-- One row per ad slot (an "avail"). Light cleanup only: types and a revenue column.
select
    slot_id,
    session_id,
    viewer_id,
    genre,
    daypart,
    break_type,
    slot_time,
    filled,
    campaign_id,
    case when filled then price_usd else 0 end as revenue_usd,
    event_date
from {{ source('raw', 'ad_slots') }}
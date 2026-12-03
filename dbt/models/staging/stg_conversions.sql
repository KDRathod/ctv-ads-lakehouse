select
    conversion_id,
    viewer_id,
    campaign_id,
    converted_at,
    order_value_usd,
    event_date
from {{ source('raw', 'conversions') }}
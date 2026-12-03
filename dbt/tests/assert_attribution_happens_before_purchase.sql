-- Last-touch attribution may only credit an impression that happened before the purchase.
select conversion_id
from {{ ref('fct_conversions') }}
where is_attributed and last_touch_at > converted_at
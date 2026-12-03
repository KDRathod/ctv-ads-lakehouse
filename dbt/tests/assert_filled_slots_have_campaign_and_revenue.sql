-- A sold slot must name its campaign and earn money; an unsold slot must do neither.
select slot_id
from {{ ref('fct_ad_slots') }}
where (filled and (campaign_id is null or revenue_usd <= 0))
   or (not filled and (campaign_id is not null or revenue_usd <> 0))
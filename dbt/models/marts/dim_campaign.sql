select campaign_id, advertiser, industry, base_cpm_usd, target_genres,
       frequency_cap, start_date, end_date
from {{ source('raw', 'campaigns') }}
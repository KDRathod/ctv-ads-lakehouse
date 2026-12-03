select viewer_id, region, device, signup_date
from {{ source('raw', 'viewers') }}

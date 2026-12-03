select
    session_id,
    viewer_id,
    title_id,
    genre,
    started_at,
    minutes_watched,
    event_date
from {{ source('raw', 'watch_sessions') }}
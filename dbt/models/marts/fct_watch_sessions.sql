-- Grain: one row per viewing session, with how many ad slots it carried.
select
    w.session_id,
    w.viewer_id,
    w.title_id,
    w.genre,
    w.started_at,
    w.minutes_watched,
    count(a.slot_id)                                   as ad_slots,
    sum(case when a.filled then 1 else 0 end)          as impressions,
    w.event_date
from {{ ref('stg_watch_sessions') }} w
left join {{ ref('stg_ad_slots') }} a on a.session_id = w.session_id
group by w.session_id, w.viewer_id, w.title_id, w.genre, w.started_at,
         w.minutes_watched, w.event_date
-- No viewer may see the same campaign more often per day than its frequency cap.
select f.viewer_id, f.campaign_id, f.event_date, count(*) as impressions
from {{ ref('fct_ad_slots') }} f
join {{ ref('dim_campaign') }} c on c.campaign_id = f.campaign_id
where f.filled
group by f.viewer_id, f.campaign_id, f.event_date, c.frequency_cap
having count(*) > c.frequency_cap
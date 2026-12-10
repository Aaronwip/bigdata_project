-- Singular test: ensure no duplicate (race_id, driver_id) rows leak into modern Gold (2011-2026).
select
    race_id,
    driver_id,
    count(*) as row_count
from {{ ref('gold_race_entries') }}
group by race_id, driver_id
having count(*) > 1

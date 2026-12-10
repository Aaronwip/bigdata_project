-- Singular test: verify every modern Grand Prix has exactly 1 race winner.
select
    race_id,
    sum(case when is_win then 1 else 0 end) as winner_count
from {{ ref('gold_race_entries') }}
group by race_id
having sum(case when is_win then 1 else 0 end) != 1

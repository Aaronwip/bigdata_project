-- Singular test: verify rates lie in [0, 100] and green-flag pit averages exclude >120s red-flag holds.
select 'invalid_era_rate' as violation, regulation_era as detail
from {{ ref('gold_era_grid_outcomes') }}
where win_rate_pct < 0 or win_rate_pct > 100
   or podium_rate_pct < 0 or podium_rate_pct > 100
   or dnf_rate_pct < 0 or dnf_rate_pct > 100

union all

select 'invalid_green_pit_sec' as violation, cast(result_id as varchar) as detail
from {{ ref('gold_race_entries') }}
where avg_green_pit_seconds is not null
  and (avg_green_pit_seconds <= 0 or avg_green_pit_seconds > 120.0)

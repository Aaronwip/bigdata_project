-- Gold Analytical Mart 3: Pit-Stop Count & Duration Impact on Positions Gained Across Eras (Finishers Only)

with finishers as (
    select *
    from {{ ref('gold_race_entries') }}
    where not did_not_start
      and not is_dnf
      and grid_position is not null
      and grid_position > 0
)

select
    regulation_era,
    pit_strategy_bucket,
    count(*) as finisher_entries,
    round(avg(grid_position), 2) as avg_grid_position,
    round(avg(position_order), 2) as avg_finish_order,
    round(avg(positions_gained), 2) as avg_positions_gained,
    round(100.0 * avg(case when is_podium then 1.0 else 0.0 end), 2) as podium_rate_pct,
    round(avg(avg_green_pit_seconds), 2) as mean_single_pit_sec,
    round(avg(total_green_pit_seconds), 2) as mean_total_pit_sec,
    round(corr(avg_green_pit_seconds, positions_gained), 4) as pit_duration_vs_gain_r
from finishers
group by regulation_era, pit_strategy_bucket
order by regulation_era, pit_strategy_bucket

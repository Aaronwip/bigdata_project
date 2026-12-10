-- Gold Analytical Mart 1: Grid Position Bucket vs. Race Outcomes Across Modern F1 Eras (2011-2026)

select
    regulation_era,
    grid_bucket,
    count(*) as entries,
    sum(case when is_win then 1 else 0 end) as wins,
    sum(case when is_podium then 1 else 0 end) as podiums,
    sum(case when is_dnf then 1 else 0 end) as dnfs,
    round(100.0 * avg(case when is_win then 1.0 else 0.0 end), 2) as win_rate_pct,
    round(100.0 * avg(case when is_podium then 1.0 else 0.0 end), 2) as podium_rate_pct,
    round(100.0 * avg(case when is_dnf then 1.0 else 0.0 end), 2) as dnf_rate_pct,
    round(avg(position_order), 2) as avg_finish_order,
    round(avg(positions_gained), 2) as avg_positions_gained,
    round(avg(points), 2) as avg_points
from {{ ref('gold_race_entries') }}
where not did_not_start
group by regulation_era, grid_bucket
order by regulation_era, avg_finish_order

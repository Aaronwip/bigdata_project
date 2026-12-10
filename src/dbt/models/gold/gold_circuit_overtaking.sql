-- Gold Analytical Mart 2: Circuit Overtaking Difficulty & Pole Conversion (2011-2026, >= 5 races)

with circuit_base as (
    select *
    from {{ ref('gold_race_entries') }}
    where not did_not_start
)

select
    circuit_id,
    circuit_name,
    circuit_country,
    count(distinct race_id) as races_count,
    count(*) as total_entries,
    round(
        100.0 * sum(case when grid_position = 1 and is_win then 1 else 0 end)
        / nullif(sum(case when grid_position = 1 then 1 else 0 end), 0),
        2
    ) as pole_to_win_pct,
    round(
        100.0 * sum(case when grid_position in (1, 2) and is_win then 1 else 0 end)
        / nullif(count(distinct race_id), 0),
        2
    ) as front_row_win_pct,
    round(
        avg(case when not is_dnf and positions_gained is not null then abs(positions_gained) end),
        2
    ) as avg_abs_position_change,
    round(
        corr(
            case when not is_dnf and grid_position > 0 then grid_position end,
            case when not is_dnf and grid_position > 0 then position_order end
        ),
        4
    ) as grid_finish_pearson_r,
    round(avg(case when not is_dnf then green_flag_pit_stops end), 2) as avg_green_pit_stops,
    round(100.0 * avg(case when is_dnf then 1.0 else 0.0 end), 2) as dnf_rate_pct
from circuit_base
group by circuit_id, circuit_name, circuit_country
having count(distinct race_id) >= 5
order by pole_to_win_pct desc, grid_finish_pearson_r desc

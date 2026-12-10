-- Core Gold Fact Table: Modern F1 Race Entries (2011-2026)
-- Grain: 1 row per (race_id, driver_id) = unique result_id across modern eras.

with pit_agg as (
    select
        race_id,
        driver_id,
        count(*) as total_pit_stops,
        sum(case when not is_red_flag_hold then 1 else 0 end) as green_flag_pit_stops,
        sum(case when is_red_flag_hold then 1 else 0 end) as red_flag_holds,
        round(avg(case when not is_red_flag_hold then duration_seconds end), 3) as avg_green_pit_seconds,
        round(sum(case when not is_red_flag_hold then duration_seconds else 0.0 end), 3) as total_green_pit_seconds
    from {{ source('silver', 'pit_stops') }}
    group by race_id, driver_id
),

modern_races as (
    select *
    from {{ source('silver', 'races') }}
    where is_modern_era = true
)

select
    res.result_id,
    res.race_id,
    r.season_year,
    r.round_number,
    r.race_name,
    r.race_date,
    r.regulation_era,
    c.circuit_id,
    c.circuit_name,
    c.country as circuit_country,
    d.driver_id,
    d.driver_code,
    d.driver_name,
    con.constructor_id,
    con.constructor_name,
    q.qualify_position,
    q.best_qualify_ms,
    res.grid_position,
    case
        when res.did_not_start then 'DNS'
        when res.started_from_pit_lane or res.grid_position is null then 'Pit Lane / Unlisted'
        when res.grid_position = 1 then 'P1 (Pole)'
        when res.grid_position between 2 and 3 then 'P2-P3 (Top 3)'
        when res.grid_position between 4 and 10 then 'P4-P10 (Top 10)'
        else 'P11+ (Back Half)'
    end as grid_bucket,
    res.finish_position,
    res.position_order,
    res.positions_gained,
    res.points,
    res.laps_completed,
    res.did_not_start,
    res.started_from_pit_lane,
    res.is_dnf,
    res.is_podium,
    res.is_win,
    st.status_label,
    st.dnf_category,
    coalesce(p.total_pit_stops, 0) as total_pit_stops,
    coalesce(p.green_flag_pit_stops, 0) as green_flag_pit_stops,
    coalesce(p.red_flag_holds, 0) as red_flag_holds,
    p.avg_green_pit_seconds,
    coalesce(p.total_green_pit_seconds, 0.0) as total_green_pit_seconds,
    case
        when coalesce(p.green_flag_pit_stops, 0) = 0 then '0 stops'
        when p.green_flag_pit_stops = 1 then '1 stop'
        when p.green_flag_pit_stops = 2 then '2 stops'
        else '3+ stops'
    end as pit_strategy_bucket
from {{ source('silver', 'results') }} as res
inner join modern_races as r
    on res.race_id = r.race_id
inner join {{ source('silver', 'circuits') }} as c
    on r.circuit_id = c.circuit_id
inner join {{ source('silver', 'drivers') }} as d
    on res.driver_id = d.driver_id
inner join {{ source('silver', 'constructors') }} as con
    on res.constructor_id = con.constructor_id
inner join {{ source('silver', 'status') }} as st
    on res.status_id = st.status_id
left join {{ source('silver', 'qualifying') }} as q
    on res.race_id = q.race_id and res.driver_id = q.driver_id
left join pit_agg as p
    on res.race_id = p.race_id and res.driver_id = p.driver_id

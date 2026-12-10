#!/usr/bin/env python3
"""Local Silver -> Gold analytical parity runner (zero external dependencies).

Mirrors the exact SQL logic and singular data quality tests of the dbt + DuckDB
project (`src/dbt/models/gold/*.sql` & `src/dbt/tests/*.sql`) against the local
Silver CSV mirror (`local_s3/user-l-louis-ece/f1/silver_csv/`) when Onyxia is
unavailable. Writes Gold tables under `local_s3/user-l-louis-ece/f1/gold_csv/`
and `data/audit/gold_results_summary.json`.

Usage:
    python src/dbt/compute_gold_local.py
"""

from __future__ import annotations

import csv
import json
import math
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def write_csv(path: Path, rows: list[dict]) -> None:
    if not rows:
        return
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def to_bool(val: str) -> bool:
    return str(val).strip().lower() == "true"


def to_int(val: str) -> int | None:
    s = str(val).strip()
    return int(s) if s != "" else None


def to_float(val: str) -> float | None:
    s = str(val).strip()
    return float(s) if s != "" else None


def pearson_r(xs: list[float], ys: list[float]) -> float | None:
    n = len(xs)
    if n < 2:
        return None
    mx = sum(xs) / n
    my = sum(ys) / n
    num = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    den_x = math.sqrt(sum((x - mx) ** 2 for x in xs))
    den_y = math.sqrt(sum((y - my) ** 2 for y in ys))
    if den_x == 0 or den_y == 0:
        return None
    return round(num / (den_x * den_y), 4)


def main() -> int:
    silver = Path("local_s3/user-l-louis-ece/f1/silver_csv")
    gold_out = Path("local_s3/user-l-louis-ece/f1/gold_csv")
    gold_out.mkdir(parents=True, exist_ok=True)

    races = {int(r["race_id"]): r for r in read_csv(silver / "races.csv") if to_bool(r["is_modern_era"])}
    circuits = {int(c["circuit_id"]): c for c in read_csv(silver / "circuits.csv")}
    drivers = {int(d["driver_id"]): d for d in read_csv(silver / "drivers.csv")}
    constructors = {int(c["constructor_id"]): c for c in read_csv(silver / "constructors.csv")}
    status = {int(s["status_id"]): s for s in read_csv(silver / "status.csv")}
    quali = {(int(q["race_id"]), int(q["driver_id"])): q for q in read_csv(silver / "qualifying.csv")}

    # Aggregate Silver pit_stops by (race_id, driver_id)
    pit_groups: dict[tuple[int, int], list[dict]] = defaultdict(list)
    for p in read_csv(silver / "pit_stops.csv"):
        pit_groups[(int(p["race_id"]), int(p["driver_id"]))].append(p)

    pit_agg: dict[tuple[int, int], dict] = {}
    for key, stops in pit_groups.items():
        green_secs = [
            float(s["duration_seconds"])
            for s in stops
            if not to_bool(s["is_red_flag_hold"])
        ]
        red_holds = sum(1 for s in stops if to_bool(s["is_red_flag_hold"]))
        pit_agg[key] = {
            "total_pit_stops": len(stops),
            "green_flag_pit_stops": len(green_secs),
            "red_flag_holds": red_holds,
            "avg_green_pit_seconds": round(sum(green_secs) / len(green_secs), 3) if green_secs else None,
            "total_green_pit_seconds": round(sum(green_secs), 3),
        }

    # 1. Build gold_race_entries (modern 2011-2026)
    entries: list[dict] = []
    for res in read_csv(silver / "results.csv"):
        rid = int(res["race_id"])
        if rid not in races:
            continue
        r = races[rid]
        cid = int(r["circuit_id"])
        did = int(res["driver_id"])
        con_id = int(res["constructor_id"])
        st_id = int(res["status_id"])
        grid = to_int(res["grid_position"])
        dns = to_bool(res["did_not_start"])
        pit_lane = to_bool(res["started_from_pit_lane"])
        if dns:
            grid_bucket = "DNS"
        elif pit_lane or grid is None:
            grid_bucket = "Pit Lane / Unlisted"
        elif grid == 1:
            grid_bucket = "P1 (Pole)"
        elif 2 <= grid <= 3:
            grid_bucket = "P2-P3 (Top 3)"
        elif 4 <= grid <= 10:
            grid_bucket = "P4-P10 (Top 10)"
        else:
            grid_bucket = "P11+ (Back Half)"

        p_info = pit_agg.get(
            (rid, did),
            {
                "total_pit_stops": 0,
                "green_flag_pit_stops": 0,
                "red_flag_holds": 0,
                "avg_green_pit_seconds": None,
                "total_green_pit_seconds": 0.0,
            },
        )
        g_stops = p_info["green_flag_pit_stops"]
        pit_bucket = (
            "0 stops" if g_stops == 0 else ("1 stop" if g_stops == 1 else ("2 stops" if g_stops == 2 else "3+ stops"))
        )
        q_info = quali.get((rid, did), {})

        entries.append(
            {
                "result_id": int(res["result_id"]),
                "race_id": rid,
                "season_year": int(r["season_year"]),
                "round_number": int(r["round_number"]),
                "race_name": r["race_name"],
                "race_date": r["race_date"],
                "regulation_era": r["regulation_era"],
                "circuit_id": cid,
                "circuit_name": circuits[cid]["circuit_name"],
                "circuit_country": circuits[cid]["country"],
                "driver_id": did,
                "driver_code": drivers[did]["driver_code"],
                "driver_name": drivers[did]["driver_name"],
                "constructor_id": con_id,
                "constructor_name": constructors[con_id]["constructor_name"],
                "qualify_position": to_int(q_info.get("qualify_position", "")),
                "best_qualify_ms": to_int(q_info.get("best_qualify_ms", "")),
                "grid_position": grid,
                "grid_bucket": grid_bucket,
                "finish_position": to_int(res["finish_position"]),
                "position_order": int(res["position_order"]),
                "positions_gained": to_int(res["positions_gained"]),
                "points": float(res["points"]),
                "laps_completed": int(res["laps_completed"]),
                "did_not_start": dns,
                "started_from_pit_lane": pit_lane,
                "is_dnf": to_bool(res["is_dnf"]),
                "is_podium": to_bool(res["is_podium"]),
                "is_win": to_bool(res["is_win"]),
                "status_label": status[st_id]["status_label"],
                "dnf_category": status[st_id]["dnf_category"],
                **p_info,
                "pit_strategy_bucket": pit_bucket,
            }
        )

    # Mirror dbt singular tests
    # Test 1: unique (race_id, driver_id)
    rd_dupes = [k for k, v in Counter((e["race_id"], e["driver_id"]) for e in entries).items() if v > 1]
    assert not rd_dupes, f"Duplicate (race_id, driver_id) in modern Gold: {rd_dupes[:5]}"

    # Test 2: exactly 1 winner per modern race
    winners_by_race = defaultdict(int)
    for e in entries:
        winners_by_race[e["race_id"]] += int(e["is_win"])
    bad_winners = {rid: cnt for rid, cnt in winners_by_race.items() if cnt != 1}
    assert not bad_winners, f"Races without exactly 1 winner: {bad_winners}"

    # Test 3: valid green-flag pit durations (0, 120]
    bad_pits = [
        e["result_id"]
        for e in entries
        if e["avg_green_pit_seconds"] is not None
        and not (0 < e["avg_green_pit_seconds"] <= 120.0)
    ]
    assert not bad_pits, f"Invalid green-flag pit seconds: {bad_pits[:5]}"

    # 2. gold_era_grid_outcomes
    eg_groups: dict[tuple[str, str], list[dict]] = defaultdict(list)
    for e in entries:
        if not e["did_not_start"]:
            eg_groups[(e["regulation_era"], e["grid_bucket"])].append(e)

    era_grid_rows: list[dict] = []
    for (era, gb), grp in sorted(eg_groups.items()):
        n = len(grp)
        wins = sum(int(e["is_win"]) for e in grp)
        pods = sum(int(e["is_podium"]) for e in grp)
        dnfs = sum(int(e["is_dnf"]) for e in grp)
        gains = [e["positions_gained"] for e in grp if e["positions_gained"] is not None]
        era_grid_rows.append(
            {
                "regulation_era": era,
                "grid_bucket": gb,
                "entries": n,
                "wins": wins,
                "podiums": pods,
                "dnfs": dnfs,
                "win_rate_pct": round(100.0 * wins / n, 2),
                "podium_rate_pct": round(100.0 * pods / n, 2),
                "dnf_rate_pct": round(100.0 * dnfs / n, 2),
                "avg_finish_order": round(sum(e["position_order"] for e in grp) / n, 2),
                "avg_positions_gained": round(sum(gains) / len(gains), 2) if gains else None,
                "avg_points": round(sum(e["points"] for e in grp) / n, 2),
            }
        )

    # 3. gold_circuit_overtaking (>= 5 modern races)
    circ_groups: dict[tuple[int, str, str], list[dict]] = defaultdict(list)
    for e in entries:
        if not e["did_not_start"]:
            circ_groups[(e["circuit_id"], e["circuit_name"], e["circuit_country"])].append(e)

    circuit_rows: list[dict] = []
    for (cid, cname, country), grp in circ_groups.items():
        race_ids = {e["race_id"] for e in grp}
        if len(race_ids) < 5:
            continue
        poles = [e for e in grp if e["grid_position"] == 1]
        pole_wins = sum(int(e["is_win"]) for e in poles)
        front_row_wins = sum(int(e["is_win"]) for e in grp if e["grid_position"] in (1, 2))
        fin_valid = [e for e in grp if (not e["is_dnf"]) and e["grid_position"] and e["grid_position"] > 0]
        abs_changes = [abs(e["positions_gained"]) for e in fin_valid if e["positions_gained"] is not None]
        r_val = pearson_r(
            [float(e["grid_position"]) for e in fin_valid],
            [float(e["position_order"]) for e in fin_valid],
        )
        finishers_all = [e for e in grp if not e["is_dnf"]]
        circuit_rows.append(
            {
                "circuit_id": cid,
                "circuit_name": cname,
                "circuit_country": country,
                "races_count": len(race_ids),
                "total_entries": len(grp),
                "pole_to_win_pct": round(100.0 * pole_wins / len(poles), 2) if poles else 0.0,
                "front_row_win_pct": round(100.0 * front_row_wins / len(race_ids), 2),
                "avg_abs_position_change": round(sum(abs_changes) / len(abs_changes), 2) if abs_changes else None,
                "grid_finish_pearson_r": r_val,
                "avg_green_pit_stops": round(
                    sum(e["green_flag_pit_stops"] for e in finishers_all) / len(finishers_all), 2
                ),
                "dnf_rate_pct": round(100.0 * sum(int(e["is_dnf"]) for e in grp) / len(grp), 2),
            }
        )
    circuit_rows.sort(key=lambda x: (-x["pole_to_win_pct"], -(x["grid_finish_pearson_r"] or 0)))

    # 4. gold_pit_strategy_impact (classified finishers with grid > 0)
    pit_strat_groups: dict[tuple[str, str], list[dict]] = defaultdict(list)
    for e in entries:
        if (not e["did_not_start"]) and (not e["is_dnf"]) and e["grid_position"] and e["grid_position"] > 0:
            pit_strat_groups[(e["regulation_era"], e["pit_strategy_bucket"])].append(e)

    pit_rows: list[dict] = []
    for (era, pb), grp in sorted(pit_strat_groups.items()):
        n = len(grp)
        with_pit = [e for e in grp if e["avg_green_pit_seconds"] is not None]
        pit_rows.append(
            {
                "regulation_era": era,
                "pit_strategy_bucket": pb,
                "finisher_entries": n,
                "avg_grid_position": round(sum(e["grid_position"] for e in grp) / n, 2),
                "avg_finish_order": round(sum(e["position_order"] for e in grp) / n, 2),
                "avg_positions_gained": round(sum(e["positions_gained"] for e in grp) / n, 2),
                "podium_rate_pct": round(100.0 * sum(int(e["is_podium"]) for e in grp) / n, 2),
                "mean_single_pit_sec": round(
                    sum(e["avg_green_pit_seconds"] for e in with_pit) / len(with_pit), 2
                )
                if with_pit
                else None,
                "mean_total_pit_sec": round(sum(e["total_green_pit_seconds"] for e in grp) / n, 2),
                "pit_duration_vs_gain_r": pearson_r(
                    [float(e["avg_green_pit_seconds"]) for e in with_pit],
                    [float(e["positions_gained"]) for e in with_pit],
                )
                if len(with_pit) >= 2
                else None,
            }
        )

    write_csv(gold_out / "gold_race_entries.csv", entries)
    write_csv(gold_out / "gold_era_grid_outcomes.csv", era_grid_rows)
    write_csv(gold_out / "gold_circuit_overtaking.csv", circuit_rows)
    write_csv(gold_out / "gold_pit_strategy_impact.csv", pit_rows)

    summary = {
        "computed_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "singular_tests_passed": 3,
        "gold_row_counts": {
            "gold_race_entries": len(entries),
            "gold_era_grid_outcomes": len(era_grid_rows),
            "gold_circuit_overtaking": len(circuit_rows),
            "gold_pit_strategy_impact": len(pit_rows),
        },
        "pole_to_win_by_era": [r for r in era_grid_rows if r["grid_bucket"] == "P1 (Pole)"],
        "top_5_hardest_overtaking_circuits": circuit_rows[:5],
        "top_5_easiest_overtaking_circuits": sorted(
            circuit_rows, key=lambda x: -(x["avg_abs_position_change"] or 0)
        )[:5],
        "pit_strategy_impact": pit_rows,
    }
    out_json = Path("data/audit/gold_results_summary.json")
    out_json.parent.mkdir(parents=True, exist_ok=True)
    out_json.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")

    print("=== Local Gold Parity Runner (Mirrors dbt + DuckDB) ===")
    print(f"All 3 dbt singular assertions PASSED | gold_race_entries = {len(entries):,} rows ({len(winners_by_race)} modern races)")
    print("\n--- Pole-to-Win & Podium Conversion by Regulation Era ---")
    for r in summary["pole_to_win_by_era"]:
        print(
            f"  {r['regulation_era']:<26} | poles={r['entries']:>3} | "
            f"win={r['win_rate_pct']:>5.2f}% | podium={r['podium_rate_pct']:>5.2f}% | "
            f"DNF={r['dnf_rate_pct']:>5.2f}% | avg_finish={r['avg_finish_order']:.2f}"
        )
    print("\n--- Top 5 Most Pole-Dominant Circuits (>=5 modern races) ---")
    for c in summary["top_5_hardest_overtaking_circuits"]:
        print(
            f"  {c['circuit_name']:<38} | races={c['races_count']:>2} | "
            f"pole->win={c['pole_to_win_pct']:>5.1f}% | r={c['grid_finish_pearson_r']:.4f} | "
            f"|delta|={c['avg_abs_position_change']:.2f}"
        )
    print("\n--- Top 5 Highest Overtaking Volatility Circuits ---")
    for c in summary["top_5_easiest_overtaking_circuits"]:
        print(
            f"  {c['circuit_name']:<38} | races={c['races_count']:>2} | "
            f"pole->win={c['pole_to_win_pct']:>5.1f}% | r={c['grid_finish_pearson_r']:.4f} | "
            f"|delta|={c['avg_abs_position_change']:.2f}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

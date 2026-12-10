#!/usr/bin/env python3
"""Generate publication-quality Gold analytical figures for the 4-page LaTeX report.

Reads the Gold analytical outputs produced by the pipeline and generates a compact
3-panel dashboard (`report/figures/f1_gold_dashboard.png`, 300 DPI) covering all
three dimensions of our Formula 1 research question:
  - Panel A: Pole-to-Win & Podium Conversion across Modern F1 Eras (2011-2026)
  - Panel B: Circuit Overtaking Landscape (Pearson r vs. Pole-to-Win %, >=5 races)
  - Panel C: Pit-Stop Count Strategy vs. Net Positions Gained across Eras

Usage:
    python src/viz/generate_charts.py
"""

from __future__ import annotations

import csv
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

ERA_ORDER = [
    "V8 (2011-2013)",
    "Turbo-Hybrid (2014-2021)",
    "Ground-Effect (2022-2025)",
    "2026 Regulations",
]
ERA_SHORT = ["V8\n(11-13)", "Turbo-Hyb\n(14-21)", "Ground-Eff\n(22-25)", "2026\nRegs"]


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def main() -> int:
    gold_dir = Path("local_s3/user-l-louis-ece/f1/gold_csv")
    out_dir = Path("report/figures")
    out_dir.mkdir(parents=True, exist_ok=True)

    era_rows = read_csv(gold_dir / "gold_era_grid_outcomes.csv")
    circ_rows = read_csv(gold_dir / "gold_circuit_overtaking.csv")
    pit_rows = read_csv(gold_dir / "gold_pit_strategy_impact.csv")

    poles_by_era = {r["regulation_era"]: r for r in era_rows if r["grid_bucket"] == "P1 (Pole)"}
    pit_by_key = {(r["regulation_era"], r["pit_strategy_bucket"]): r for r in pit_rows}

    plt.rcParams.update(
        {
            "font.size": 8.5,
            "axes.titlesize": 9.5,
            "axes.titleweight": "bold",
            "axes.labelsize": 8.5,
            "xtick.labelsize": 7.8,
            "ytick.labelsize": 7.8,
            "legend.fontsize": 7.5,
        }
    )

    fig, axes = plt.subplots(1, 3, figsize=(12.6, 3.65), dpi=300)

    # ------------------------------------------------------------------
    # Panel A: Pole-to-Win % & Podium % by Modern Regulation Era
    # ------------------------------------------------------------------
    ax = axes[0]
    x = np.arange(len(ERA_ORDER))
    width = 0.36
    win_vals = [float(poles_by_era[e]["win_rate_pct"]) for e in ERA_ORDER]
    pod_vals = [float(poles_by_era[e]["podium_rate_pct"]) for e in ERA_ORDER]

    b1 = ax.bar(x - width / 2, win_vals, width, label="Pole -> Win %", color="#C8102E")
    b2 = ax.bar(x + width / 2, pod_vals, width, label="Pole -> Podium %", color="#1F4E79")
    for bars in (b1, b2):
        for bar in bars:
            h = bar.get_height()
            ax.annotate(
                f"{h:.1f}",
                xy=(bar.get_x() + bar.get_width() / 2, h),
                xytext=(0, 2),
                textcoords="offset points",
                ha="center",
                va="bottom",
                fontsize=7.0,
            )
    ax.set_xticks(x)
    ax.set_xticklabels(ERA_SHORT)
    ax.set_ylim(0, 100)
    ax.set_ylabel("Conversion Rate (%)")
    ax.set_title("(a) Pole Conversion Across Modern Eras")
    ax.grid(axis="y", linestyle="--", alpha=0.35)
    ax.legend(loc="lower right", frameon=True)

    # ------------------------------------------------------------------
    # Panel B: Circuit Overtaking Landscape (26 circuits >= 5 races)
    # ------------------------------------------------------------------
    ax = axes[1]
    rs = [float(c["grid_finish_pearson_r"]) for c in circ_rows]
    p2w = [float(c["pole_to_win_pct"]) for c in circ_rows]
    deltas = [float(c["avg_abs_position_change"]) for c in circ_rows]
    sizes = [int(c["races_count"]) * 7.5 for c in circ_rows]

    sc = ax.scatter(rs, p2w, s=sizes, c=deltas, cmap="viridis_r", alpha=0.85, edgecolors="#222", linewidth=0.5)
    cbar = fig.colorbar(sc, ax=ax, pad=0.02)
    cbar.set_label("Mean |Delta Pos|", fontsize=7.5)
    cbar.ax.tick_params(labelsize=7.0)

    label_offsets = {
        "Circuit Park Zandvoort": ("Zandvoort", (5, -10)),
        "Circuit de Monaco": ("Monaco", (-32, 6)),
        "Shanghai International Circuit": ("Shanghai", (-38, -12)),
        "Marina Bay Street Circuit": ("Singapore", (-42, 4)),
        "Yas Marina Circuit": ("Abu Dhabi", (-48, -14)),
        "Sepang International Circuit": ("Sepang", (6, 2)),
        "Baku City Circuit": ("Baku", (6, -4)),
        "Sochi Autodrom": ("Sochi", (6, 2)),
        "Autódromo José Carlos Pace": ("Interlagos", (7, 6)),
    }
    for c in circ_rows:
        cname = c["circuit_name"]
        if cname in label_offsets:
            short, offset = label_offsets[cname]
            ax.annotate(
                short,
                (float(c["grid_finish_pearson_r"]), float(c["pole_to_win_pct"])),
                xytext=offset,
                textcoords="offset points",
                fontsize=6.8,
                fontweight="normal",
                arrowprops={"arrowstyle": "-", "color": "#666", "lw": 0.45},
            )

    ax.set_xlabel("Grid-to-Finish Pearson r (Finishers)")
    ax.set_ylabel("Pole-to-Win Rate (%)")
    ax.set_ylim(15, 108)
    ax.set_title("(b) Circuit Overtaking Landscape (>=5 Races)")
    ax.grid(True, linestyle="--", alpha=0.35)

    # ------------------------------------------------------------------
    # Panel C: Pit-Stop Strategy vs. Net Positions Gained (Finishers)
    # ------------------------------------------------------------------
    ax = axes[2]
    buckets = ["1 stop", "2 stops", "3+ stops"]
    colors = ["#2A9D8F", "#E9C46A", "#E76F51"]
    w3 = 0.25
    for idx, (bucket, color) in enumerate(zip(buckets, colors)):
        vals = [float(pit_by_key[(e, bucket)]["avg_positions_gained"]) for e in ERA_ORDER]
        bars = ax.bar(x + (idx - 1) * w3, vals, w3, label=bucket, color=color)
        for bar in bars:
            h = bar.get_height()
            ax.annotate(
                f"{h:+.1f}",
                xy=(bar.get_x() + bar.get_width() / 2, h),
                xytext=(0, 2),
                textcoords="offset points",
                ha="center",
                va="bottom",
                fontsize=6.4,
            )

    ax.axhline(0, color="#333", linewidth=0.7)
    ax.set_xticks(x)
    ax.set_xticklabels(ERA_SHORT)
    ax.set_ylim(0, 2.55)
    ax.set_ylabel("Mean Net Positions Gained")
    ax.set_title("(c) Pit-Stop Count vs. Positions Gained")
    ax.grid(axis="y", linestyle="--", alpha=0.35)
    ax.legend(loc="upper right", frameon=True)

    fig.tight_layout(w_pad=1.6)
    out_path = out_dir / "f1_gold_dashboard.png"
    fig.savefig(out_path, dpi=300, bbox_inches="tight")
    plt.close(fig)
    print(f"[OK] Saved 3-panel Gold figure to {out_path} ({out_path.stat().st_size:,} bytes)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

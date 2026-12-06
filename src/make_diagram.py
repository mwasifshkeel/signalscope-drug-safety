"""Draw docs/architecture.png."""
import pathlib

import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

ROOT = pathlib.Path(__file__).resolve().parents[1]
BOXES = [
    (0.2, 3.2, "Open-Meteo\nair quality + weather\n(JSON, no key)", "#e8eef5"),
    (2.6, 3.2, "src/ingest.py\n(laptop)", "#e8eef5"),
    (5.0, 3.2, "data/raw CSV\nuntouched\n+ Databricks volume", "#e8eef5"),
    (0.2, 1.6, "Bronze Delta\nbrz_aq, brz_wx\nall strings", "#f3e3d3"),
    (2.6, 1.6, "Silver Delta\nslv_hourly\ntyped, deduped, joined", "#f3e3d3"),
    (5.0, 1.6, "Gold Delta\ngld_daily_city\ndaily, labels", "#f3e3d3"),
    (7.6, 3.2, "Databricks SQL\ndashboard", "#dcebdc"),
    (7.6, 1.6, "Gold CSV\n(export)", "#dcebdc"),
    (7.6, 0.0, "Snowflake\nSTG_DAILY, stream,\ntask, CUR_DAILY", "#dcebdc"),
    (5.0, 0.0, "Power BI\n3 pages", "#dcebdc"),
    (2.6, 0.0, "Postgres (local)\nstand-in for\nAzure SQL / RDS", "#dcebdc"),
]
ARROWS = [(0, 1), (1, 2), (2, 3), (3, 4), (4, 5), (5, 6), (5, 7), (7, 8), (8, 9), (7, 10)]


def main():
    fig, ax = plt.subplots(figsize=(12, 6))
    ax.set_xlim(-0.2, 10.4); ax.set_ylim(-0.3, 4.6); ax.axis("off")
    w, h = 2.2, 1.1
    centre, patches = {}, {}
    for i, (x, y, text, col) in enumerate(BOXES):
        patches[i] = FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.03", fc=col, ec="#555")
        ax.add_patch(patches[i])
        ax.text(x + w / 2, y + h / 2, text, ha="center", va="center", fontsize=9)
        centre[i] = (x + w / 2, y + h / 2)
    for a, b in ARROWS:
        ax.add_patch(FancyArrowPatch(centre[a], centre[b], arrowstyle="->", mutation_scale=14,
                                     color="#333", patchA=patches[a], patchB=patches[b], shrinkA=2, shrinkB=2))
    ax.text(5.1, 4.45, "Smog and Heat Watch Pakistan", ha="center", fontsize=13, weight="bold")
    ax.text(5.1, -0.28, "Secrets: none for Open-Meteo. Snowflake password only in a git-ignored .env",
            ha="center", fontsize=8, color="#555")
    fig.savefig(ROOT / "docs/architecture.png", dpi=130, bbox_inches="tight")


if __name__ == "__main__":
    main()

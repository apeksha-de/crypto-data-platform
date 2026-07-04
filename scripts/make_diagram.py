"""Generate the architecture diagram PNG for the README."""
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch

NAVY = "#1F3A5F"
TEAL = "#2A9D8F"
AMBER = "#E9A23B"
GREY = "#5A6672"
LIGHT = "#F4F1EA"
INK = "#1A1A1A"

fig, ax = plt.subplots(figsize=(13, 6.2), dpi=150)
ax.set_xlim(0, 13)
ax.set_ylim(0, 6.2)
ax.axis("off")
fig.patch.set_facecolor("white")


def box(x, y, w, h, title, sub, fc, tc="white"):
    ax.add_patch(FancyBboxPatch(
        (x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.12",
        linewidth=0, facecolor=fc, zorder=2))
    ax.text(x + w / 2, y + h * 0.62, title, ha="center", va="center",
            fontsize=11, fontweight="bold", color=tc, zorder=3)
    ax.text(x + w / 2, y + h * 0.28, sub, ha="center", va="center",
            fontsize=8, color=tc, zorder=3)


def arrow(x1, y1, x2, y2, color=GREY):
    ax.add_patch(FancyArrowPatch(
        (x1, y1), (x2, y2), arrowstyle="-|>", mutation_scale=16,
        linewidth=2, color=color, zorder=1,
        connectionstyle="arc3,rad=0"))


# Title
ax.text(0.2, 5.95, "Crypto Analytics Data Platform", fontsize=16,
        fontweight="bold", color=INK)
ax.text(0.2, 5.6, "End-to-end modern data stack  ·  Bronze → Silver → Gold (Medallion)",
        fontsize=10, color=GREY)

# Orchestration banner
ax.add_patch(FancyBboxPatch((0.2, 4.75), 12.6, 0.62,
             boxstyle="round,pad=0.02,rounding_size=0.1",
             linewidth=1.5, edgecolor=NAVY, facecolor=LIGHT, zorder=2))
ax.text(6.5, 5.06, "APACHE AIRFLOW  —  orchestration (dependencies · retries · reconciliation gate)",
        ha="center", va="center", fontsize=10, fontweight="bold", color=NAVY)

# Pipeline row (y ~ 3.0)
y = 3.0
h = 1.15
box(0.2, y, 1.9, h, "CoinGecko API", "public · no key", GREY)
box(2.6, y, 2.5, h, "S3  ·  Bronze", "raw JSON (immutable)", AMBER, INK)
box(5.55, y, 2.5, h, "PySpark  ·  Silver", "clean · typed · deduped", TEAL)
box(8.5, y, 2.0, h, "S3  ·  Silver", "Parquet, partitioned", AMBER, INK)
box(10.9, y, 1.9, h, "Snowflake", "warehouse (raw)", NAVY)

# Gold row (y ~ 1.15)
yg = 1.15
box(8.5, yg, 4.3, 1.05, "dbt  ·  Gold models", "", NAVY)
ax.text(10.65, yg + 0.72, "dbt — Gold layer", ha="center",
        fontsize=10.5, fontweight="bold", color="white", zorder=3)
ax.text(10.65, yg + 0.34,
        "staging → marts · incremental fact · SCD2 snapshot · tests",
        ha="center", fontsize=7.6, color="white", zorder=3)

# Arrows across pipeline
arrow(2.1, y + h / 2, 2.6, y + h / 2)
arrow(5.1, y + h / 2, 5.55, y + h / 2)
arrow(8.05, y + h / 2, 8.5, y + h / 2)
arrow(10.5, y + h / 2, 10.9, y + h / 2)
# Snowflake -> dbt (down)
arrow(11.85, y, 10.65, yg + 1.05, color=NAVY)

# Airflow triggers (dotted down-ticks)
for cx in [1.15, 3.85, 6.8, 9.5, 11.85]:
    ax.plot([cx, cx], [4.75, 4.2], linestyle=(0, (1, 1.5)),
            color=NAVY, linewidth=1.2, zorder=1)

# Layer captions
ax.text(3.85, 2.75, "BRONZE", ha="center", fontsize=8, fontweight="bold", color=AMBER)
ax.text(6.8, 2.75, "SILVER", ha="center", fontsize=8, fontweight="bold", color=TEAL)
ax.text(10.65, 2.75, "GOLD", ha="center", fontsize=8, fontweight="bold", color=NAVY)

# Footer: local vs cloud
ax.text(0.2, 0.55, "Runs fully local:", fontsize=8.5, fontweight="bold", color=INK)
ax.text(0.2, 0.22,
        "LocalStack = S3   ·   local PySpark = Glue/EMR   ·   Postgres = Snowflake   ·   Docker Compose",
        fontsize=8.5, color=GREY)

plt.savefig("/home/claude/de-pipeline/docs/architecture.png",
            bbox_inches="tight", facecolor="white", pad_inches=0.25)
print("architecture.png written")

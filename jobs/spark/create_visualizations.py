
import os
import pandas as pd
import matplotlib.pyplot as plt

# =====================================================
# 1. PATH CONFIGURATION
# =====================================================

BASE_DIR = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "../..")
)

DATA_DIR = os.path.join(BASE_DIR, "data", "processed")
OUTPUT_DIR = os.path.join(BASE_DIR, "output", "visualizations")

os.makedirs(OUTPUT_DIR, exist_ok=True)

summary_path = os.path.join(
    DATA_DIR, "cluster_summary_v3.csv"
)

zone_path = os.path.join(
    DATA_DIR, "zone_data_v3.csv"
)


# =====================================================
# 2. LOAD DATA
# =====================================================

summary = pd.read_csv(summary_path)
zones = pd.read_csv(zone_path)

print("========== DATA INFORMATION ==========")
print("Cluster summary:", len(summary))
print("Zone data:", len(zones))


# =====================================================
# 3. DATA VALIDATION
# =====================================================

summary_required = [
    "cluster",
    "total_zones",
    "avg_trips_per_zone",
    "avg_revenue_per_trip",
    "avg_distance",
    "avg_tip"
]

zones_required = [
    "cluster",
    "total_trips",
    "avg_revenue_per_trip",
    "Zone"
]

for column in summary_required:
    if column not in summary.columns:
        raise ValueError(
            f"Missing column in cluster summary: {column}"
        )

for column in zones_required:
    if column not in zones.columns:
        raise ValueError(
            f"Missing column in zone data: {column}"
        )


# =====================================================
# 4. CLUSTER CONFIGURATION
# =====================================================

cluster_names = {
    0: "Zona Aktivitas Relatif Rendah",
    1: "Zona Perkotaan Permintaan Tinggi",
    2: "Zona Bandara dan Bernilai Tinggi"
}

cluster_colors = {
    0: "#1F77B4",
    1: "#FF7F0E",
    2: "#2CA02C"
}

summary["cluster"] = summary["cluster"].astype(int)
zones["cluster"] = zones["cluster"].astype(int)

summary["cluster_name"] = summary["cluster"].map(
    cluster_names
)

zones["cluster_name"] = zones["cluster"].map(
    cluster_names
)

if summary["cluster_name"].isna().any():
    raise ValueError("Unknown cluster ID found in summary.")

if zones["cluster_name"].isna().any():
    raise ValueError("Unknown cluster ID found in zone data.")

# Keep cluster order consistent
summary = summary.sort_values(
    "cluster"
).reset_index(drop=True)


# =====================================================
# 5. GLOBAL PLOT STYLE
# =====================================================

plt.rcParams.update({
    "figure.facecolor": "white",
    "axes.facecolor": "white",
    "savefig.facecolor": "white",
    "axes.edgecolor": "#333333",
    "axes.labelcolor": "#222222",
    "text.color": "#222222",
    "xtick.color": "#222222",
    "ytick.color": "#222222",
    "font.family": "DejaVu Sans",
    "font.size": 10,
    "axes.titlesize": 14,
    "axes.titleweight": "bold",
    "axes.labelsize": 11,
    "legend.fontsize": 9,
    "figure.dpi": 120
})


# =====================================================
# 6. HELPER FUNCTIONS
# =====================================================

def get_cluster_colors(data):
    return [
        cluster_colors[int(c)]
        for c in data["cluster"]
    ]


def add_horizontal_labels(ax, bars, fmt="{:,.0f}"):
    """Add value labels at the end of horizontal bars."""

    for bar in bars:
        value = bar.get_width()

        ax.annotate(
            fmt.format(value),
            xy=(
                value,
                bar.get_y() + bar.get_height() / 2
            ),
            xytext=(6, 0),
            textcoords="offset points",
            ha="left",
            va="center",
            fontsize=9,
            fontweight="bold"
        )


def format_horizontal_chart(ax):
    ax.grid(
        axis="x",
        linestyle="--",
        alpha=0.3
    )

    ax.set_axisbelow(True)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)


def format_vertical_chart(ax):
    ax.grid(
        axis="y",
        linestyle="--",
        alpha=0.3
    )

    ax.set_axisbelow(True)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)


def save_plot(filename):
    plt.tight_layout()

    plt.savefig(
        os.path.join(OUTPUT_DIR, filename),
        dpi=300,
        bbox_inches="tight"
    )

    plt.close()
    print("[SAVED]", filename)


# =====================================================
# 7. VISUALIZATION 01:
# CLUSTER DISTRIBUTION
# =====================================================

fig, ax = plt.subplots(figsize=(11, 6))

bars = ax.barh(
    summary["cluster_name"],
    summary["total_zones"],
    color=get_cluster_colors(summary),
    height=0.6
)

add_horizontal_labels(
    ax,
    bars,
    "{:,.0f}"
)

ax.set_title(
    "Distribusi Zona Taksi Berdasarkan Cluster",
    pad=15
)

ax.set_xlabel("Jumlah Zona")
ax.set_ylabel("Kelompok Cluster")

ax.invert_yaxis()

format_horizontal_chart(ax)

save_plot("01_cluster_distribution.png")


# =====================================================
# 8. VISUALIZATION 02:
# AVERAGE TRIPS PER ZONE
# =====================================================

fig, ax = plt.subplots(figsize=(11, 5.5))

# Order: Cluster 2, 1, 0
plot_data = summary.sort_values(
    "cluster",
    ascending=False
).reset_index(drop=True)

bars = ax.barh(
    plot_data["cluster_name"],
    plot_data["avg_trips_per_zone"],
    color=get_cluster_colors(plot_data),
    height=0.55
)

add_horizontal_labels(
    ax,
    bars,
    "{:,.0f}"
)

# Symlog scale to accommodate different cluster magnitudes
ax.set_xscale(
    "symlog",
    linthresh=1000,
    linscale=1
)

ax.set_title(
    "Rata-rata Perjalanan per Zona",
    pad=15
)

ax.set_xlabel(
    "Rata-rata Jumlah Perjalanan (Skala Logaritmik)"
)

ax.set_ylabel("Kelompok Cluster")

format_horizontal_chart(ax)

save_plot("02_average_trips.png")


# =====================================================
# 9. VISUALIZATION 03:
# AVERAGE TOTAL TRIP AMOUNT PER TRIP
# =====================================================

fig, ax = plt.subplots(figsize=(11, 6))

bars = ax.barh(
    summary["cluster_name"],
    summary["avg_revenue_per_trip"],
    color=get_cluster_colors(summary),
    height=0.6
)

add_horizontal_labels(
    ax,
    bars,
    "${:.2f}"
)

ax.set_title(
    "Rata-rata Total Nilai Perjalanan per Trip",
    pad=15
)

ax.set_xlabel(
    "Rata-rata Total Nilai Perjalanan (USD)"
)

ax.set_ylabel("Kelompok Cluster")

ax.invert_yaxis()

format_horizontal_chart(ax)

save_plot("03_average_revenue.png")


# =====================================================
# 10. VISUALIZATION 04:
# AVERAGE DISTANCE AND TIP
# =====================================================

fig, axes = plt.subplots(
    1,
    2,
    figsize=(15, 6)
)

# -----------------------------------------------------
# Average Distance
# -----------------------------------------------------

bars1 = axes[0].barh(
    summary["cluster_name"],
    summary["avg_distance"],
    color=get_cluster_colors(summary),
    height=0.6
)

add_horizontal_labels(
    axes[0],
    bars1,
    "{:.2f}"
)

axes[0].set_title(
    "Rata-rata Jarak Perjalanan"
)

axes[0].set_xlabel("Jarak (Mil)")
axes[0].set_ylabel("Kelompok Cluster")

axes[0].invert_yaxis()

format_horizontal_chart(axes[0])


# -----------------------------------------------------
# Average Tip
# -----------------------------------------------------

bars2 = axes[1].barh(
    summary["cluster_name"],
    summary["avg_tip"],
    color=get_cluster_colors(summary),
    height=0.6
)

add_horizontal_labels(
    axes[1],
    bars2,
    "${:.2f}"
)

axes[1].set_title(
    "Rata-rata Tip per Perjalanan"
)

axes[1].set_xlabel("Rata-rata Tip (USD)")
axes[1].set_ylabel("Kelompok Cluster")

axes[1].invert_yaxis()

format_horizontal_chart(axes[1])

fig.suptitle(
    "Karakteristik Jarak Perjalanan dan Tip",
    fontsize=15,
    fontweight="bold"
)

save_plot("04_distance_and_tip.png")


# =====================================================
# 11. VISUALIZATION 05:
# TRIP VOLUME VS AVERAGE TOTAL TRIP AMOUNT
# =====================================================

fig, ax = plt.subplots(figsize=(11, 7))

for cluster_id in sorted(
    zones["cluster"].dropna().unique()
):

    cluster_id = int(cluster_id)

    cluster_data = zones[
        zones["cluster"] == cluster_id
    ]

    ax.scatter(
        cluster_data["total_trips"],
        cluster_data["avg_revenue_per_trip"],
        color=cluster_colors[cluster_id],
        label=cluster_names[cluster_id],
        alpha=0.75,
        s=55,
        edgecolors="white",
        linewidths=0.5
    )


# Logarithmic X-axis
ax.set_xscale(
    "symlog",
    linthresh=100
)


# -----------------------------------------------------
# Airport Annotations
# -----------------------------------------------------

airport_names = [
    "JFK Airport",
    "LaGuardia Airport"
]

for airport in airport_names:

    airport_data = zones[
        zones["Zone"] == airport
    ]

    if not airport_data.empty:

        row = airport_data.iloc[0]

        ax.annotate(
            airport,
            (
                row["total_trips"],
                row["avg_revenue_per_trip"]
            ),
            xytext=(8, 8),
            textcoords="offset points",
            fontsize=9,
            fontweight="bold",
            arrowprops={
                "arrowstyle": "->",
                "color": "#333333",
                "lw": 0.8
            }
        )


ax.set_title(
    "Hubungan Volume Perjalanan dan Rata-rata "
    "Total Nilai Perjalanan",
    pad=15
)

ax.set_xlabel(
    "Jumlah Perjalanan (Skala Logaritmik)"
)

ax.set_ylabel(
    "Rata-rata Total Nilai Perjalanan per Trip (USD)"
)

ax.legend(
    title="Kelompok Cluster",
    frameon=True,
    facecolor="white",
    edgecolor="#CCCCCC"
)

ax.grid(
    linestyle="--",
    alpha=0.3
)

ax.spines["top"].set_visible(False)
ax.spines["right"].set_visible(False)

save_plot("05_trip_volume_vs_revenue.png")


# =====================================================
# 12. COMPLETION
# =====================================================

print("\n========== VISUALIZATION COMPLETED ==========")

print("Output directory:", OUTPUT_DIR)

visualization_files = [
    "01_cluster_distribution.png",
    "02_average_trips.png",
    "03_average_revenue.png",
    "04_distance_and_tip.png",
    "05_trip_volume_vs_revenue.png"
]

total_saved = 0

for filename in visualization_files:

    file_path = os.path.join(
        OUTPUT_DIR,
        filename
    )

    if os.path.exists(file_path):
        print("[SAVED]", filename)
        total_saved += 1
    else:
        print("[MISSING]", filename)

print("\nTotal visualizations:", total_saved)

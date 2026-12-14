
import os
import pandas as pd
import matplotlib.pyplot as plt
import numpy as np

# =====================================================
# 1. CONFIGURATION
# =====================================================

BASE_DIR = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "../..")
)

DATA_DIR = os.path.join(BASE_DIR, "data", "processed")
OUTPUT_DIR = os.path.join(
    BASE_DIR, "output", "visualizations"
)

os.makedirs(OUTPUT_DIR, exist_ok=True)

# Load datasets
borough = pd.read_csv(
    os.path.join(DATA_DIR, "borough_demand.csv")
)

top_zones = pd.read_csv(
    os.path.join(DATA_DIR, "top_zones.csv")
)

top_amount = pd.read_csv(
    os.path.join(DATA_DIR, "top_revenue_zones.csv")
)

borough_day = pd.read_csv(
    os.path.join(DATA_DIR, "borough_day_demand.csv")
)

daily = pd.read_csv(
    os.path.join(DATA_DIR, "average_daily_demand.csv")
)

# Handle missing values
borough["pickup_borough"] = (
    borough["pickup_borough"]
    .fillna("Unknown")
    .astype(str)
)

top_zones["pickup_zone"] = (
    top_zones["pickup_zone"]
    .fillna("Unknown")
    .astype(str)
)

top_amount["pickup_zone"] = (
    top_amount["pickup_zone"]
    .fillna("Unknown")
    .astype(str)
)

# =====================================================
# 2. HELPER
# =====================================================

def save_plot(filename):
    plt.tight_layout()
    plt.savefig(
        os.path.join(OUTPUT_DIR, filename),
        dpi=300,
        bbox_inches="tight"
    )
    plt.close()
    print(f"[SAVED] {filename}")


# =====================================================
# 3. VISUALIZATION 06:
# PICKUP DEMAND BY BOROUGH
# =====================================================

plot_data = borough.sort_values(
    "total_trips", ascending=True
)

plt.figure(figsize=(10, 6))

plt.barh(
    plot_data["pickup_borough"],
    plot_data["total_trips"]
)

plt.title(
    "Total Taxi Trips by Pickup Borough",
    fontsize=14,
    fontweight="bold"
)
plt.xlabel("Total Trips")
plt.ylabel("Pickup Borough")
plt.grid(axis="x", alpha=0.3)

save_plot("06_borough_demand.png")


# =====================================================
# 4. VISUALIZATION 07:
# TOP 10 PICKUP ZONES
# =====================================================

plot_data = top_zones.nlargest(
    10, "total_trips"
).sort_values("total_trips")

plt.figure(figsize=(11, 7))

plt.barh(
    plot_data["pickup_zone"],
    plot_data["total_trips"]
)

plt.title(
    "Top 10 Pickup Zones by Trip Volume",
    fontsize=14,
    fontweight="bold"
)
plt.xlabel("Total Trips")
plt.ylabel("Pickup Zone")
plt.grid(axis="x", alpha=0.3)

save_plot("07_top_pickup_zones.png")


# =====================================================
# 5. VISUALIZATION 08:
# TOP 10 ZONES BY TOTAL TRIP AMOUNT
# =====================================================

plot_data = top_amount.nlargest(
    10, "total_revenue"
).sort_values("total_revenue")

plt.figure(figsize=(11, 7))

plt.barh(
    plot_data["pickup_zone"],
    plot_data["total_revenue"]
)

plt.title(
    "Top 10 Pickup Zones by Total Trip Amount",
    fontsize=14,
    fontweight="bold"
)
plt.xlabel("Total Trip Amount (USD)")
plt.ylabel("Pickup Zone")
plt.grid(axis="x", alpha=0.3)

save_plot("08_top_revenue_zones.png")


# =====================================================
# 6. VISUALIZATION 10:
# WEEKDAY VS WEEKEND BY BOROUGH
# =====================================================

pivot_data = borough_day.pivot(
    index="pickup_borough",
    columns="day_type",
    values="total_trips"
).fillna(0)

pivot_data = pivot_data.sort_values(
    "Weekday", ascending=False
)

x = np.arange(len(pivot_data))
width = 0.38

plt.figure(figsize=(12, 6))

plt.bar(
    x - width / 2,
    pivot_data["Weekday"],
    width,
    label="Weekday"
)

plt.bar(
    x + width / 2,
    pivot_data["Weekend"],
    width,
    label="Weekend"
)

plt.title(
    "Taxi Demand by Borough: Weekday vs Weekend",
    fontsize=14,
    fontweight="bold"
)
plt.xlabel("Pickup Borough")
plt.ylabel("Total Trips")
plt.xticks(x, pivot_data.index, rotation=30, ha="right")
plt.legend()
plt.grid(axis="y", alpha=0.3)

save_plot("10_borough_weekday_weekend.png")


# =====================================================
# 7. VISUALIZATION 11:
# AVERAGE DAILY TRIPS AND TRIP AMOUNT
# =====================================================

daily = daily.sort_values(
    "day_type",
    ascending=False
)

x = np.arange(len(daily))
width = 0.35

fig, ax1 = plt.subplots(figsize=(9, 6))

ax1.bar(
    x - width / 2,
    daily["avg_trips_per_day"],
    width,
    label="Average Trips per Day"
)

ax1.set_ylabel("Average Trips per Day")
ax1.set_xticks(x)
ax1.set_xticklabels(daily["day_type"])
ax1.set_xlabel("Day Type")

ax2 = ax1.twinx()

ax2.bar(
    x + width / 2,
    daily["avg_revenue_per_day"],
    width,
    label="Average Trip Amount per Day",
    hatch="//",
    alpha=0.6
)

ax2.set_ylabel("Average Trip Amount per Day (USD)")

fig.suptitle(
    "Average Daily Trips and Trip Amount: Weekday vs Weekend",
    fontsize=14,
    fontweight="bold"
)

handles1, labels1 = ax1.get_legend_handles_labels()
handles2, labels2 = ax2.get_legend_handles_labels()

ax1.legend(
    handles1 + handles2,
    labels1 + labels2,
    loc="upper center"
)

ax1.grid(axis="y", alpha=0.3)

save_plot("11_average_daily_demand.png")


# =====================================================
# 8. COMPLETED
# =====================================================

print("\n========== VISUALIZATION COMPLETED ==========")
print("Output directory:", OUTPUT_DIR)
print("Total visualizations: 5")

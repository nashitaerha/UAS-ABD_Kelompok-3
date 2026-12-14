
import os
import pandas as pd
import matplotlib.pyplot as plt

# =====================================================
# 1. CONFIGURATION
# =====================================================

BASE_DIR = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "../..")
)

INPUT_PATH = os.path.join(
    BASE_DIR,
    "data",
    "processed",
    "hourly_day_demand.csv"
)

OUTPUT_DIR = os.path.join(
    BASE_DIR,
    "output",
    "visualizations"
)

os.makedirs(OUTPUT_DIR, exist_ok=True)


# =====================================================
# 2. LOAD AND VALIDATE DATA
# =====================================================

df = pd.read_csv(INPUT_PATH)

required_columns = [
    "pickup_hour",
    "day_type",
    "total_trips"
]

for column in required_columns:
    if column not in df.columns:
        raise ValueError(
            f"Missing required column: {column}"
        )

df["pickup_hour"] = pd.to_numeric(
    df["pickup_hour"], errors="coerce"
)

df["total_trips"] = pd.to_numeric(
    df["total_trips"], errors="coerce"
)

df = df.dropna(
    subset=["pickup_hour", "day_type", "total_trips"]
)

df["pickup_hour"] = df["pickup_hour"].astype(int)

# Validate hour range
if not df["pickup_hour"].between(0, 23).all():
    raise ValueError("Pickup hour must be between 0 and 23.")

# Validate day type
valid_day_types = ["Weekday", "Weekend"]

df = df[
    df["day_type"].isin(valid_day_types)
].copy()


# =====================================================
# 3. CALCULATE AVERAGE HOURLY DEMAND PER DAY
# =====================================================

# January 2024:
# 23 weekdays and 8 weekend days

days = {
    "Weekday": 23,
    "Weekend": 8
}

df["avg_trips_per_hour_per_day"] = (
    df["total_trips"] /
    df["day_type"].map(days)
)

# Ensure there is only one record
# for each hour and day type
if df.duplicated(
    subset=["pickup_hour", "day_type"]
).any():
    raise ValueError(
        "Duplicate records found for pickup_hour and day_type."
    )

# Pivot data
plot_data = df.pivot(
    index="pickup_hour",
    columns="day_type",
    values="avg_trips_per_hour_per_day"
).reindex(range(24))

# Validate complete hourly data
if plot_data.isna().any().any():
    raise ValueError(
        "Some hourly data is missing. "
        "Expected 24 hours for both Weekday and Weekend."
    )


# =====================================================
# 4. VISUALIZATION 09:
# AVERAGE HOURLY DEMAND
# =====================================================

plt.figure(figsize=(13, 6))

for day_type in valid_day_types:
    plt.plot(
        plot_data.index,
        plot_data[day_type],
        marker="o",
        linewidth=2,
        label=day_type
    )

plt.title(
    "Average Hourly Taxi Demand per Day: Weekday vs Weekend",
    fontsize=14,
    fontweight="bold"
)

plt.xlabel("Pickup Hour")
plt.ylabel("Average Trips per Hour per Day")

plt.xticks(range(24))
plt.legend(title="Day Type")
plt.grid(alpha=0.3)

plt.tight_layout()


# =====================================================
# 5. SAVE VISUALIZATION
# =====================================================

output_path = os.path.join(
    OUTPUT_DIR,
    "09_hourly_demand_comparison.png"
)

plt.savefig(
    output_path,
    dpi=300,
    bbox_inches="tight"
)

plt.close()

print("[SAVED] 09_hourly_demand_comparison.png")
print("========== COMPLETED ==========")

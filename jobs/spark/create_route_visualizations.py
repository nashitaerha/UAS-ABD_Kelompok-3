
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
    "route_summary.csv"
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

print("========== ROUTE SUMMARY DATA ==========")
print("Total routes:", len(df))

required_columns = [
    "pickup_zone",
    "dropoff_zone",
    "total_trips",
    "total_revenue",
    "avg_revenue_per_trip",
    "avg_tip",
    "avg_distance",
    "total_distance",
    "revenue_per_mile"
]

for column in required_columns:
    if column not in df.columns:
        raise ValueError(
            f"Missing required column: {column}"
        )

# Handle missing zone names
df["pickup_zone"] = (
    df["pickup_zone"]
    .fillna("Unknown")
    .astype(str)
)

df["dropoff_zone"] = (
    df["dropoff_zone"]
    .fillna("Unknown")
    .astype(str)
)

# Create route label
df["route"] = (
    df["pickup_zone"] + " → " + df["dropoff_zone"]
)

# Convert numeric columns
numeric_columns = [
    "total_trips",
    "total_revenue",
    "avg_revenue_per_trip",
    "avg_tip",
    "avg_distance",
    "total_distance",
    "revenue_per_mile"
]

for column in numeric_columns:
    df[column] = pd.to_numeric(
        df[column],
        errors="coerce"
    )


# =====================================================
# 3. VISUALIZATION 12:
# TOP 10 ROUTES BY TRIP VOLUME
# =====================================================

top_trips = (
    df.dropna(subset=["total_trips"])
    .sort_values("total_trips", ascending=False)
    .head(10)
    .sort_values("total_trips")
)

plt.figure(figsize=(12, 7))

plt.barh(
    top_trips["route"],
    top_trips["total_trips"]
)

plt.title(
    "Top 10 Taxi Routes by Trip Volume",
    fontsize=14,
    fontweight="bold"
)
plt.xlabel("Total Trips")
plt.ylabel("Route")
plt.grid(axis="x", alpha=0.3)
plt.tight_layout()

plt.savefig(
    os.path.join(
        OUTPUT_DIR,
        "12_top_routes_by_trips.png"
    ),
    dpi=300,
    bbox_inches="tight"
)

plt.close()

print("[SAVED] 12_top_routes_by_trips.png")


# =====================================================
# 4. VISUALIZATION 13:
# TOP 10 ROUTES BY TOTAL TRIP AMOUNT
# =====================================================

top_amount = (
    df.dropna(subset=["total_revenue"])
    .sort_values("total_revenue", ascending=False)
    .head(10)
    .sort_values("total_revenue")
)

plt.figure(figsize=(12, 7))

plt.barh(
    top_amount["route"],
    top_amount["total_revenue"]
)

plt.title(
    "Top 10 Taxi Routes by Total Trip Amount",
    fontsize=14,
    fontweight="bold"
)
plt.xlabel("Total Trip Amount (USD)")
plt.ylabel("Route")
plt.grid(axis="x", alpha=0.3)
plt.tight_layout()

plt.savefig(
    os.path.join(
        OUTPUT_DIR,
        "13_top_routes_by_revenue.png"
    ),
    dpi=300,
    bbox_inches="tight"
)

plt.close()

print("[SAVED] 13_top_routes_by_revenue.png")


# =====================================================
# 5. VISUALIZATION 14:
# TOP 10 ROUTES BY TRIP AMOUNT PER MILE
# =====================================================

amount_per_mile_data = df[
    (df["revenue_per_mile"].notna()) &
    (df["avg_distance"] >= 1) &
    (df["total_trips"] >= 100)
].copy()

top_amount_per_mile = (
    amount_per_mile_data
    .sort_values(
        "revenue_per_mile",
        ascending=False
    )
    .head(10)
    .sort_values("revenue_per_mile")
)

plt.figure(figsize=(12, 7))

plt.barh(
    top_amount_per_mile["route"],
    top_amount_per_mile["revenue_per_mile"]
)

plt.title(
    "Top 10 Routes by Trip Amount per Mile",
    fontsize=14,
    fontweight="bold"
)
plt.xlabel("Trip Amount per Mile (USD/mile)")
plt.ylabel("Route")
plt.grid(axis="x", alpha=0.3)
plt.tight_layout()

plt.savefig(
    os.path.join(
        OUTPUT_DIR,
        "14_top_routes_by_revenue_per_mile.png"
    ),
    dpi=300,
    bbox_inches="tight"
)

plt.close()

print("[SAVED] 14_top_routes_by_revenue_per_mile.png")


# =====================================================
# 6. VISUALIZATION 15:
# TOP 10 ROUTES BY AVERAGE TIP PER TRIP
# =====================================================

tip_data = df[
    (df["total_trips"] >= 100) &
    (df["avg_tip"].notna())
].copy()

top_avg_tip = (
    tip_data
    .sort_values("avg_tip", ascending=False)
    .head(10)
    .sort_values("avg_tip")
)

plt.figure(figsize=(12, 7))

plt.barh(
    top_avg_tip["route"],
    top_avg_tip["avg_tip"]
)

plt.title(
    "Top 10 Routes by Average Tip per Trip",
    fontsize=14,
    fontweight="bold"
)
plt.xlabel("Average Tip per Trip (USD)")
plt.ylabel("Route")
plt.grid(axis="x", alpha=0.3)
plt.tight_layout()

plt.savefig(
    os.path.join(
        OUTPUT_DIR,
        "15_top_routes_by_average_tip.png"
    ),
    dpi=300,
    bbox_inches="tight"
)

plt.close()

print("[SAVED] 15_top_routes_by_average_tip.png")


# =====================================================
# 7. COMPLETED
# =====================================================

print("\n========== VISUALIZATION COMPLETED ==========")
print("Output directory:", OUTPUT_DIR)
print("Total visualizations: 4")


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


# =====================================================
# 2. LOAD DATA
# =====================================================

payment_summary = pd.read_csv(
    os.path.join(DATA_DIR, "payment_summary.csv")
)

payment_distribution = pd.read_csv(
    os.path.join(DATA_DIR, "payment_distribution.csv")
)

regular_payment = pd.read_csv(
    os.path.join(DATA_DIR, "regular_payment.csv")
)


# =====================================================
# 3. VALIDATE AND CONVERT DATA
# =====================================================

required_columns = {
    "summary": [
        "payment_method",
        "total_trips",
        "total_amount_sum",
        "avg_total_amount",
        "avg_fare_amount",
        "avg_tip_amount"
    ],
    "distribution": [
        "payment_method",
        "total_trips",
        "trip_percentage"
    ],
    "regular": [
        "payment_method",
        "avg_total_amount",
        "avg_fare_amount",
        "avg_tip_amount"
    ]
}

datasets = {
    "summary": payment_summary,
    "distribution": payment_distribution,
    "regular": regular_payment
}

for name, columns in required_columns.items():
    for column in columns:
        if column not in datasets[name].columns:
            raise ValueError(
                f"Missing column '{column}' in {name} dataset."
            )

summary_numeric = [
    "total_trips",
    "total_amount_sum",
    "avg_total_amount",
    "avg_fare_amount",
    "avg_tip_amount"
]

distribution_numeric = [
    "total_trips",
    "trip_percentage"
]

regular_numeric = [
    "avg_total_amount",
    "avg_fare_amount",
    "avg_tip_amount"
]

for column in summary_numeric:
    payment_summary[column] = pd.to_numeric(
        payment_summary[column],
        errors="coerce"
    )

for column in distribution_numeric:
    payment_distribution[column] = pd.to_numeric(
        payment_distribution[column],
        errors="coerce"
    )

for column in regular_numeric:
    regular_payment[column] = pd.to_numeric(
        regular_payment[column],
        errors="coerce"
    )

print("========== PAYMENT DATA ==========")
print("Payment summary:", len(payment_summary))
print("Payment distribution:", len(payment_distribution))
print("Regular payment:", len(regular_payment))


# =====================================================
# 4. VISUALIZATION 16:
# PAYMENT METHOD DISTRIBUTION
# =====================================================

plot_data = payment_distribution.dropna(
    subset=["total_trips", "trip_percentage"]
).sort_values(
    "total_trips",
    ascending=True
).copy()

fig, ax = plt.subplots(figsize=(11, 6))

bars = ax.barh(
    plot_data["payment_method"].astype(str),
    plot_data["total_trips"]
)

ax.set_title(
    "Payment Method Distribution",
    fontsize=15,
    fontweight="bold"
)

ax.set_xlabel("Number of Trips")
ax.set_ylabel("Payment Method")

max_value = plot_data["total_trips"].max()
ax.set_xlim(0, max_value * 1.25)

for bar, trips, percentage in zip(
    bars,
    plot_data["total_trips"],
    plot_data["trip_percentage"]
):
    ax.text(
        bar.get_width() + max_value * 0.01,
        bar.get_y() + bar.get_height() / 2,
        f"{trips:,.0f} ({percentage:.2f}%)",
        va="center",
        fontsize=9
    )

ax.grid(axis="x", alpha=0.3)
plt.tight_layout()

plt.savefig(
    os.path.join(
        OUTPUT_DIR,
        "16_payment_distribution.png"
    ),
    dpi=300,
    bbox_inches="tight"
)

plt.close()

print("[SAVED] 16_payment_distribution.png")


# =====================================================
# 5. VISUALIZATION 17:
# TOTAL TRIP AMOUNT BY PAYMENT METHOD
# =====================================================

plot_data = payment_summary.dropna(
    subset=["total_amount_sum"]
).sort_values(
    "total_amount_sum",
    ascending=True
).copy()

plot_data["amount_million"] = (
    plot_data["total_amount_sum"] / 1_000_000
)

fig, ax = plt.subplots(figsize=(11, 6))

bars = ax.barh(
    plot_data["payment_method"].astype(str),
    plot_data["amount_million"]
)

ax.set_title(
    "Total Trip Amount by Payment Method",
    fontsize=15,
    fontweight="bold"
)

ax.set_xlabel("Total Trip Amount (Million USD)")
ax.set_ylabel("Payment Method")

max_value = plot_data["amount_million"].max()
ax.set_xlim(0, max_value * 1.25)

for bar, value in zip(
    bars,
    plot_data["amount_million"]
):
    ax.text(
        bar.get_width() + max_value * 0.01,
        bar.get_y() + bar.get_height() / 2,
        f"${value:.2f}M",
        va="center",
        fontsize=9
    )

ax.grid(axis="x", alpha=0.3)
plt.tight_layout()

plt.savefig(
    os.path.join(
        OUTPUT_DIR,
        "17_payment_revenue.png"
    ),
    dpi=300,
    bbox_inches="tight"
)

plt.close()

print("[SAVED] 17_payment_revenue.png")


# =====================================================
# 6. VISUALIZATION 18:
# CASH VS CREDIT CARD
# =====================================================

comparison = regular_payment[
    regular_payment["payment_method"].isin(
        ["Cash", "Credit Card"]
    )
].copy()

comparison = comparison.set_index("payment_method")

methods = ["Cash", "Credit Card"]

if not all(method in comparison.index for method in methods):
    raise ValueError(
        "Cash or Credit Card data is missing."
    )

metrics = [
    ("avg_fare_amount", "Average Fare Amount"),
    ("avg_total_amount", "Average Total Trip Amount")
]

x = np.arange(len(methods))
width = 0.35

fig, ax = plt.subplots(figsize=(10, 6))

for i, (column, label) in enumerate(metrics):

    values = [
        comparison.loc[method, column]
        for method in methods
    ]

    positions = x + (i - 0.5) * width

    bars = ax.bar(
        positions,
        values,
        width,
        label=label
    )

    for bar, value in zip(bars, values):
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            bar.get_height(),
            f"${value:.2f}",
            ha="center",
            va="bottom",
            fontsize=10
        )

ax.set_title(
    "Average Fare and Total Trip Amount:\n"
    "Cash vs Credit Card",
    fontsize=15,
    fontweight="bold"
)

ax.set_xlabel("Payment Method")
ax.set_ylabel("Average Amount (USD)")

ax.set_xticks(x)
ax.set_xticklabels(methods)

max_y = comparison[
    ["avg_fare_amount", "avg_total_amount"]
].max().max()

ax.set_ylim(0, max_y * 1.2)

ax.legend()
ax.grid(axis="y", alpha=0.3)

plt.tight_layout()

plt.savefig(
    os.path.join(
        OUTPUT_DIR,
        "18_cash_vs_credit_card.png"
    ),
    dpi=300,
    bbox_inches="tight"
)

plt.close()

print("[SAVED] 18_cash_vs_credit_card.png")


# =====================================================
# 7. COMPLETED
# =====================================================

print("\n========== VISUALIZATION COMPLETED ==========")
print("Output directory:", OUTPUT_DIR)
print("Total visualizations: 3")

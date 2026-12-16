import glob, os
import pandas as pd
import matplotlib.pyplot as plt

os.makedirs("reports/figures", exist_ok=True)

def load(name):
    return pd.concat(pd.read_parquet(f) for f in glob.glob(f"data/gold/{name}/*.parquet"))

def save(filename):
    plt.tight_layout()
    plt.savefig(f"reports/figures/{filename}")
    plt.close()

z = load("zone_revenue").nlargest(15, "rev_per_min").sort_values("rev_per_min")
z.plot.barh(x="pu_zone", y="rev_per_min", legend=False)
plt.xlabel("Median revenue per paid minute ($)"); plt.ylabel("")
plt.title("Highest-earning pickup zones")
save("01_zone_revenue.png")

h = load("hourly_profile")
h = h[h.taxi_type == "yellow"].sort_values("pickup_hour")

fig, (ax1, ax2) = plt.subplots(2, 1, sharex=True, figsize=(8, 6))
ax1.plot(h["pickup_hour"], h["rev_per_min"], marker="o", color="#185FA5")
ax1.set_ylabel("Revenue per paid minute ($)")
ax1.grid(alpha=0.3)
ax2.bar(h["pickup_hour"], h["trips"] / 1e6, color="#BA7517")
ax2.set_ylabel("Trips (millions)")
ax2.set_xlabel("Hour of day")
ax2.set_xticks(range(0, 24, 2))
ax2.grid(axis="y", alpha=0.3)
plt.suptitle("Yellow taxi: revenue per paid minute and trip volume by hour")
save("02_hourly_profile.png")

f = load("fee_impact")
f = f[f.pu_borough != "EWR"]
f.plot.bar(x="pu_borough", y="pct_change", rot=0, legend=False)
plt.xlabel(""); plt.ylabel("Change in average fare (%)")
plt.title("Fare change after the congestion fee, by borough")
save("03_fee_impact.png")

print("wrote 3 figures")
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

load("zone_revenue").nlargest(15, "rev_per_min").plot.barh(x="pu_zone", y="rev_per_min", legend=False)
plt.xlabel("Median revenue per paid minute ($)"); plt.ylabel("")
plt.title("Highest-earning pickup zones")
save("01_zone_revenue.png")

load("hourly_profile").pivot(index="pickup_hour", columns="taxi_type", values="rev_per_min").plot()
plt.xlabel("Hour of day"); plt.ylabel("Revenue per paid minute ($)")
plt.title("Revenue per minute by hour")
save("02_hourly_profile.png")

load("fee_impact").plot.bar(x="pu_borough", y="pct_change", rot=0, legend=False)
plt.xlabel(""); plt.ylabel("Change in average fare (%)")
plt.title("Fare change after the congestion fee, by borough")
save("03_fee_impact.png")

print("wrote 3 figures")
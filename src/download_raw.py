import os, urllib.request

BASE = "https://d37ci6vzurychx.cloudfront.net"
RAW = "data/raw"
os.makedirs(RAW, exist_ok=True)

def fetch(url, dest):
    if os.path.exists(dest):
        return print(f"  skip {os.path.basename(dest)}")
    print(f"  get  {os.path.basename(dest)} ...", end="", flush=True)
    tmp = dest + ".part"            # avoid a corrupt file if the connection drops
    urllib.request.urlretrieve(url, tmp)
    os.replace(tmp, dest)
    print(f" {os.path.getsize(dest)/1_048_576:.1f} MB")

for taxi in ["yellow", "green"]:
    for year in [2024, 2025]:
        for month in range(1, 13):
            name = f"{taxi}_tripdata_{year}-{month:02d}.parquet"
            fetch(f"{BASE}/trip-data/{name}", f"{RAW}/{name}")

fetch(f"{BASE}/misc/taxi_zone_lookup.csv", f"{RAW}/taxi_zone_lookup.csv")

gb = sum(os.path.getsize(f"{RAW}/{f}") for f in os.listdir(RAW)) / 1_073_741_824
print(f"\nTotal raw corpus: {gb:.2f} GB")
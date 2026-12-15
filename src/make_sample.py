import os, shutil
import pyarrow.parquet as pq

SRC, DST, N = "data/raw", "data/sample", 50_000
os.makedirs(DST, exist_ok=True)

# One file per schema variant: yellow/green x 2024/2025.
for name in ["yellow_tripdata_2024-06.parquet", "yellow_tripdata_2025-06.parquet",
             "green_tripdata_2024-06.parquet",  "green_tripdata_2025-06.parquet"]:
    t = pq.read_table(f"{SRC}/{name}").slice(0, N)
    pq.write_table(t, f"{DST}/{name}")
    print(f"{name}: {t.num_rows} rows, {os.path.getsize(f'{DST}/{name}')/1_048_576:.1f} MB")

shutil.copy(f"{SRC}/taxi_zone_lookup.csv", DST)
# B142_Data_Integration-NYC Taxi Big Data Pipeline 

** Student ** : Azad
** Student ID ** : GH1037672

#DATASET 

**Source :**  https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
** Public Repository Listing :** https://registry.opendata.aws/nyc-tlc-trip-records-pds/

48 monthly paraquet files ( Yellow and Green Taxi , 2024-01 to 2025-12)

The complete files are not commited as git files as github doesnt allow files over 100 MB , so distributing several gigabytes of data threw git is inappropriate src/download_raw.py is set in a way to reproduce it exactly from the source URL.

A 200,000 row sample covering all four schema variants (Yellow / Green X 2024/2025) is commited under sample/so the pipeline can run without a full download.

#Enviroment 

Python 3.11 , Pyspark 4.3.0 , OpenJDK 21.

python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt

On windows, spark additionally requires winutils.exe and hadoop.dll in %HADOOP_HOME%/bin 

#Running The Pipeline 

python src/download_raw.py     # fetch the full corpus (once, ~1.5 GB)
python src/01_bronze.py        # ingestion and schema alignment
python src/02_silver.py        # cleaning and taxi zone join
python src/03_gold.py          # Spark SQL analyses
python src/04_charts.py        # figures
python src/05_benchmark.py     # performance comparisons


#Support Script 
check_bronze.py : verifies row counts , column count and schema merge , checking that the data is correct after ingestion , ehile checking for case variant duplicate columnns.

explain_plan.py : prints the physical query plan pushdown ,partition pruning and broadcasting join selection .

make_sample.py : builds the commited sample from the full dataset 


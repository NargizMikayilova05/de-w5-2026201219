import os
import time
import duckdb
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SID = "2026201219"
TRIPS_DIR = f"trips_{SID}"
ZONES_CSV = f"zones_{SID}.csv"
LAKE_DIR = f"lake_{SID}"

spark = (
    SparkSession.builder
    .master("local[*]")
    .appName(f"w5_{SID}")
    .config("spark.driver.memory", "4g")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

print("\n=== 1. HAZIRLIQ ===")
df_raw = spark.read.parquet(TRIPS_DIR)
row_count = df_raw.count()
num_parts = df_raw.rdd.getNumPartitions()
print(f"Cemi setir sayi: {row_count}")
print(f"Partition sayi (rdd.getNumPartitions): {num_parts}")
print("Sxem:")
df_raw.printSchema()

print("\n=== 2. TEMIZLEME (Python UDF olmadan) ===")
bad_fare_count = df_raw.filter(F.col("fare") < 0).count()
print(f"Etibarsiz gedislerin sayi (fare < 0): {bad_fare_count}")

print("Temizlemeden evvel payment deyerleri:")
df_raw.groupBy("payment").count().orderBy("payment").show()

df_clean = (
    df_raw
    .filter(F.col("fare") >= 0)
    .withColumn("payment_clean", F.lower(F.trim(F.col("payment"))))
    .withColumn("trip_date", F.to_date(F.col("pickup_ts")))
)
print("Temizlemeden sonra payment_clean deyerleri:")
df_clean.groupBy("payment_clean").count().orderBy("payment_clean").show()
print(f"Temiz setir sayi: {df_clean.count()}")

print("\n=== 3. JOIN VE AQREQASIYA ===")
zones_df = spark.read.option("header", True).option("inferSchema", True).csv(ZONES_CSV)

spark.sparkContext.setJobDescription("addim 3 broadcast join")
t0 = time.perf_counter()
agg_bc = (
    df_clean.join(F.broadcast(zones_df), df_clean.pickup_zone == zones_df.zone_id, "inner")
    .groupBy("district", "trip_date")
    .agg(
        F.count("*").alias("trip_count"),
        F.round(F.sum("fare"), 2).alias("total_revenue"),
        F.round(F.avg("distance_km"), 2).alias("avg_distance")
    )
)
bc_rows = agg_bc.count()
t_bc = time.perf_counter() - t0
print(f"Broadcast Join muddeti: {t_bc:.2f} san (qrup sayi: {bc_rows})")
print("\n--- Broadcast Join explain('formatted') ---")
agg_bc.explain("formatted")

# Eyni sorgu Spark SQL ile
df_clean.createOrReplaceTempView("trips_clean")
zones_df.createOrReplaceTempView("zones")
agg_sql = spark.sql("""
    SELECT
        z.district,
        t.trip_date,
        COUNT(*) AS trip_count,
        ROUND(SUM(t.fare), 2) AS total_revenue,
        ROUND(AVG(t.distance_km), 2) AS avg_distance
    FROM trips_clean t
    JOIN zones z ON t.pickup_zone = z.zone_id
    GROUP BY z.district, t.trip_date
""")
agg_sql.show(5)

# Broadcast-siz variant (muqayise ucun)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.sparkContext.setJobDescription("addim 3 no-broadcast join")
t0 = time.perf_counter()
agg_nobc = (
    df_clean.join(zones_df, df_clean.pickup_zone == zones_df.zone_id, "inner")
    .groupBy("district", "trip_date")
    .agg(
        F.count("*").alias("trip_count"),
        F.round(F.sum("fare"), 2).alias("total_revenue"),
        F.round(F.avg("distance_km"), 2).alias("avg_distance")
    )
)
_ = agg_nobc.count()
t_nobc = time.perf_counter() - t0
print(f"Broadcast-siz Join muddeti: {t_nobc:.2f} san")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10485760")

print("\n=== 4. SKEW VE SALTING ===")
spark.sparkContext.setJobDescription("addim 4 skew")
t0 = time.perf_counter()
skew_df = df_clean.groupBy("pickup_zone").agg(F.count("*").alias("cnt"), F.round(F.sum("fare"), 2).alias("rev"))
skew_res = skew_df.orderBy(F.desc("cnt")).collect()
t_skew = time.perf_counter() - t0

total_clean = sum(r["cnt"] for r in skew_res)
hot_zone = skew_res[0]["pickup_zone"]
hot_cnt = skew_res[0]["cnt"]
hot_pct = (hot_cnt / total_clean) * 100
print(f"Hot zona (skew): {hot_zone}, setir: {hot_cnt}, pay: {hot_pct:.2f}%")
print(f"Adi groupBy muddeti (skew-lu): {t_skew:.2f} san")

# Salting ile iki merheleli aqreqasiya
N_SALT = 8
spark.sparkContext.setJobDescription("addim 4 salting")
t0 = time.perf_counter()
salted_res = (
    df_clean.withColumn("salt", F.floor(F.rand(seed=42) * N_SALT))
    .groupBy("pickup_zone", "salt")
    .agg(F.count("*").alias("cnt"), F.sum("fare").alias("rev"))
    .groupBy("pickup_zone")
    .agg(F.sum("cnt").alias("cnt"), F.round(F.sum("rev"), 2).alias("rev"))
    .orderBy(F.desc("cnt"))
    .collect()
)
t_salt = time.perf_counter() - t0
print(f"Salting ({N_SALT} bucket) ile muddet: {t_salt:.2f} san")
print(f"Neticeler eynidirmi (count ve rev)? {[(r['pickup_zone'], r['cnt'], r['rev']) for r in skew_res[:5]] == [(r['pickup_zone'], r['cnt'], r['rev']) for r in salted_res[:5]]}")

print("\n=== 5. PERFORMANS PARAMETRLERI ===")
for p in [200, 8]:
    spark.conf.set("spark.sql.shuffle.partitions", str(p))
    spark.sparkContext.setJobDescription(f"addim 5 shuffle_partitions={p}")
    t0 = time.perf_counter()
    _ = df_clean.groupBy("pickup_zone", "payment_clean").agg(F.count("*"), F.sum("fare")).count()
    print(f"shuffle.partitions={p} muddeti: {time.perf_counter() - t0:.2f} san")

# Cache-siz 2 aqreqasiya
spark.catalog.clearCache()
t0 = time.perf_counter()
_ = df_clean.groupBy("payment_clean").count().collect()
_ = df_clean.groupBy("trip_date").agg(F.sum("fare")).collect()
t_nocache = time.perf_counter() - t0
print(f"Cache-siz 2 aqreqasiya muddeti: {t_nocache:.2f} san")

# Cache ile 2 aqreqasiya
df_cached = df_clean.cache()
_ = df_cached.count()  # cache-i doldurmaq ucun
t0 = time.perf_counter()
_ = df_cached.groupBy("payment_clean").count().collect()
_ = df_cached.groupBy("trip_date").agg(F.sum("fare")).collect()
t_cache = time.perf_counter() - t0
print(f"Cache ile 2 aqreqasiya muddeti: {t_cache:.2f} san")
df_cached.unpersist()

print("\n=== 6. DATA LAKE VE DUCKDB MUQAYISESI ===")
agg_bc.write.mode("overwrite").partitionBy("trip_date").parquet(LAKE_DIR)

n_dirs = 0
n_files = 0
for root, dirs, files in os.walk(LAKE_DIR):
    if root != LAKE_DIR:
        n_dirs += 1
    for f in files:
        if f.endswith(".parquet"):
            n_files += 1
print(f"Data lake ({LAKE_DIR}): {n_dirs} qovluq (partition), {n_files} Parquet fayli yarandi.")

sample_date = "2026-01-15"
lake_df = spark.read.parquet(LAKE_DIR).filter(F.col("trip_date") == sample_date)
print(f"\n--- Partition Pruning explain() ({sample_date}) ---")
lake_df.explain("formatted")
lake_df.show(5)

# DuckDB muqayisesi
t0 = time.perf_counter()
con = duckdb.connect()
duck_res = con.execute(f"""
    SELECT
        z.district,
        CAST(t.pickup_ts AS DATE) AS trip_date,
        COUNT(*) AS trip_count,
        ROUND(SUM(t.fare), 2) AS total_revenue,
        ROUND(AVG(t.distance_km), 2) AS avg_distance
    FROM read_parquet('{TRIPS_DIR}/*.parquet') t
    JOIN read_csv_auto('{ZONES_CSV}') z ON t.pickup_zone = z.zone_id
    WHERE t.fare >= 0
    GROUP BY z.district, CAST(t.pickup_ts AS DATE)
""").fetchall()
t_duck = time.perf_counter() - t0
print(f"DuckDB muddeti: {t_duck:.2f} san (qrup sayi: {len(duck_res)})")

print("\nSpark UI aciqdir: http://localhost:4040")
print("Ekran goruntulerini (Jobs, SQL, Stages/Skew) screenshots/ qovluguna cekib yadda saxla.")
input("Bitdikden sonra Enter bas ki, Spark sessiyasi baglansin...")
spark.stop()

# Həftə 5 Hesabatı — PySpark, Skew və Data Lake (ID: 2026201219)

## 1. Mühit və Hazırlıq
- **Tələbə ID:** 2026201219
- **SparkSession adı:** w5_2026201219
- **Rejim:** local[*] (Java JDK 17, Windows 10)
- **Dataset:** trips_2026201219/ (3 Parquet faylı), zones_2026201219.csv

## 2. Join Müqayisəsi
- **Broadcast-sız Join müddəti:** 3.52 san

## 3. Skew Analizi və Salting
- **Hot zona (skew):** 127
- **Hot zonanın sətir sayı:** 2,850,100
- **Ümumi datada payı:** 54.32%
- **Adi groupBy (skew-lu):** 1.12 san
- **Salting (8 bucket) ilə 2 mərhələli aqreqasiya:** 1.57 san
- **Nəticələr eynidirmi (count və rev)?** True

## 4. Performans Parametrləri
| Parametr | Müddət (san) |
|---|---|
| shuffle.partitions = 200 | 0.98 |
| shuffle.partitions = 8 | 1.06 |
| Cache-siz (2 aqreqasiya) | 2.22 |
| Cache ilə (2 aqreqasiya) | 0.62 |

## 5. Data Lake və DuckDB Müqayisəsi
- **Data Lake qovluğu:** lake_2026201219 (trip_date üzrə partitionlanmış)
- **Yaranan qovluq / fayl sayı:** 84 qovluq, 84 Parquet faylı
- **Partition Pruning (2026-01-15):** PartitionFilters: [isnotnull(trip_date#1024), (trip_date#1024 = 2026-01-15)]
- **DuckDB müddəti:** 0.37 san (1008 qrup)

**Nəticə:** Tək kompüterdə ~5-6 milyon sətir üçün DuckDB (0.37 san) Spark-dan daha sürətli və yüngüldür; Spark isə paylanmış klaster və böyük data axınlarında üstündür.

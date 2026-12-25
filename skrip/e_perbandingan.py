import os
import sys
os.chdir(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

import statistics
import time

# Paksa Spark memakai Python yang sama dengan yang menjalankan skrip ini
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType,
                               StructField, StructType, TimestampType)

CSV = "data/sensor.csv"
PARQUET = "data/sensor_parquet"
SKEMA = StructType([
    StructField("waktu",            TimestampType(), True),
    StructField("id_sensor",        StringType(), True),
    StructField("lokasi",           StringType(), True),
    StructField("suhu",             DoubleType(), True),
    StructField("kelembapan",       DoubleType(), True),
    StructField("cahaya",           IntegerType(), True),
    StructField("kelembapan_tanah", DoubleType(), True),
])

spark = (SparkSession.builder.master("local[2]").appName("E-Perbandingan")
         .config("spark.sql.shuffle.partitions", "8")
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.python.worker.faulthandler.enabled", "true")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
sc = spark.sparkContext


def judul(t):
    print(f"\n{'-' * 70}\n  {t}\n{'-' * 70}")


# =====================================================================
judul("E1. Perbedaan antarlokasi: efek lokasi, atau efek masing-masing sensor?")
# =====================================================================
df = (spark.read.parquet(PARQUET).filter("suhu IS NOT NULL AND suhu > -900"))
per_sensor = (df.groupBy("lokasi", "id_sensor")
                .agg(F.round(F.avg("suhu"), 3).alias("rerata_suhu")))
print("  Rerata suhu tiap sensor, dikelompokkan per lokasi (min dan max di dalam lokasi):")
(per_sensor.groupBy("lokasi")
           .agg(F.count("*").alias("jumlah_sensor"),
                F.min("rerata_suhu").alias("sensor_terendah"),
                F.max("rerata_suhu").alias("sensor_tertinggi"),
                F.round(F.max("rerata_suhu") - F.min("rerata_suhu"), 3).alias("selisih_dalam_lokasi"),
                F.round(F.avg("rerata_suhu"), 3).alias("rerata_lokasi"))
           .orderBy("lokasi").show())
antar = per_sensor.groupBy("lokasi").agg(F.avg("rerata_suhu").alias("r")).agg(
    F.round(F.max("r") - F.min("r"), 3)).first()[0]
dalam = (per_sensor.groupBy("lokasi")
         .agg((F.max("rerata_suhu") - F.min("rerata_suhu")).alias("s"))
         .agg(F.round(F.max("s"), 3)).first()[0])
print(f"  selisih rerata ANTAR lokasi (terbesar)        : {antar} C")
print(f"  selisih antarsensor DI DALAM satu lokasi (maks): {dalam} C")

# =====================================================================
judul("E2. Pertanyaan yang sama dengan RDD, DataFrame (CSV), DataFrame (Parquet), SQL")
# =====================================================================
# Pertanyaan: rata-rata suhu tiap lokasi (sama dengan Pertemuan 5, 6, dan 10).

def jalur_rdd():
    return (mentah.filter(lambda b: b != kepala)
                  .map(lambda b: b.split(","))
                  .filter(lambda k: k[3] != "" and float(k[3]) > -900)
                  .map(lambda k: (k[2], (float(k[3]), 1)))
                  .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
                  .mapValues(lambda v: v[0] / v[1])
                  .collect())


def jalur_df_csv():
    return (spark.read.csv(CSV, header=True, schema=SKEMA)
            .filter("suhu IS NOT NULL AND suhu > -900")
            .groupBy("lokasi").agg(F.avg("suhu").alias("rerata")).collect())


def jalur_df_parquet():
    return (spark.read.parquet(PARQUET)
            .filter("suhu IS NOT NULL AND suhu > -900")
            .groupBy("lokasi").agg(F.avg("suhu").alias("rerata")).collect())


def jalur_sql():
    spark.read.csv(CSV, header=True, schema=SKEMA).createOrReplaceTempView("s")
    return spark.sql("SELECT lokasi, AVG(suhu) AS rerata FROM s "
                     "WHERE suhu IS NOT NULL AND suhu > -900 GROUP BY lokasi").collect()


def ukur(fungsi, ulang=3):
    fungsi()                                  # pemanasan
    waktu = []
    for _ in range(ulang):
        mulai = time.perf_counter()
        fungsi()
        waktu.append(time.perf_counter() - mulai)
    return statistics.median(waktu)


# Uji RDD sekali. Kalau worker Python crash, errornya tertangkap di sini
rdd_ok = False
try:
    mentah = sc.textFile(CSV, 8)
    kepala = mentah.first()
    jalur_rdd()
    rdd_ok = True
except Exception as e:
    print("  RDD GAGAL:", type(e).__name__, str(e)[:300])
    print("  -> RDD dilewati, tiga jalur lain tetap diukur.")

hasil = {}
if rdd_ok:
    hasil["RDD (CSV)"] = jalur_rdd
hasil["DataFrame API (CSV)"] = jalur_df_csv
hasil["DataFrame API (Parquet)"] = jalur_df_parquet
hasil["Spark SQL (CSV)"] = jalur_sql

# Pemeriksaan: semua jalur memberi jawaban yang sama
if rdd_ok:
    acuan_nama, acuan_fn = "RDD", jalur_rdd
else:
    acuan_nama, acuan_fn = "DataFrame Parquet", jalur_df_parquet
acuan = {r[0]: round(r[1], 4) for r in acuan_fn()}
for nama, f in hasil.items():
    cocok = {r[0]: round(r[1], 4) for r in f()} == acuan
    print(f"  jawaban {nama:<26} sama dengan {acuan_nama} : {cocok}")

print(f"\n  {'cara':<28}{'waktu (detik, nilai tengah)':>30}")
waktu = {}
if not rdd_ok:
    print(f"  {'RDD (CSV)':<28}{'GAGAL (worker crash)':>30}")
for nama, f in hasil.items():
    waktu[nama] = ukur(f)
    print(f"  {nama:<28}{waktu[nama]:>30.2f}")

if rdd_ok:
    print(f"\n  DataFrame (CSV) lebih cepat {waktu['RDD (CSV)'] / waktu['DataFrame API (CSV)']:.1f} kali daripada RDD")
    print(f"  DataFrame (Parquet) lebih cepat {waktu['RDD (CSV)'] / waktu['DataFrame API (Parquet)']:.1f} kali daripada RDD")
print(f"  DataFrame (Parquet) lebih cepat {waktu['DataFrame API (CSV)'] / waktu['DataFrame API (Parquet)']:.1f} kali daripada DataFrame (CSV)")
print("\n  Panjang kode inti: RDD 6 operasi berantai, DataFrame 3 operasi, SQL 1 kueri")

spark.stop()
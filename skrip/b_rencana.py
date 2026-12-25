import os
os.chdir(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

import json
import time
import urllib.request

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

spark = (SparkSession.builder.master("local[2]").appName("B-Rencana")
         .config("spark.sql.shuffle.partitions", "8")
         .config("spark.ui.showConsoleProgress", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# Byte dan stage diambil dari penghitung bawaan Spark (sumber yang sama dengan tab Stages di Spark UI)
DASAR = spark.sparkContext.uiWebUrl
APP = json.load(urllib.request.urlopen(f"{DASAR}/api/v1/applications"))[0]["id"]


def daftar_stage():
    return json.load(urllib.request.urlopen(f"{DASAR}/api/v1/applications/{APP}/stages"))


def kueri(df):
    """Kueri dari P1 (A2): persen waktu suhu > 32 C per lokasi."""
    return (df.filter("suhu IS NOT NULL AND suhu > -900")
              .groupBy("lokasi")
              .agg(F.count("*").alias("total"),
                   F.sum(F.when(F.col("suhu") > 32, 1).otherwise(0)).alias("panas"))
              .withColumn("persen_panas", F.round(F.col("panas") / F.col("total") * 100, 2)))


ringkasan = {}
for nama, df in [("CSV", spark.read.csv(CSV, header=True, schema=SKEMA)),
                 ("PARQUET", spark.read.parquet(PARQUET))]:
    print("\n" + "=" * 72)
    print(f"  {nama}: explain(True)")
    print("=" * 72)
    q = kueri(df)
    q.explain(True)

    sebelum = {s["stageId"] for s in daftar_stage()}
    q.collect()                      # action: baru di sini pekerjaan berjalan
    time.sleep(1.5)
    baru = [s for s in daftar_stage() if s["stageId"] not in sebelum]
    baru.sort(key=lambda s: s["stageId"])

    print(f"\n  --- Stage yang terbentuk untuk {nama} ---")
    for s in baru:
        print(f"  stage {s['stageId']:>3} | {s['status']:<9} | tugas={s['numTasks']:>3} | "
              f"input={s['inputBytes']:>12,} byte | shuffle write={s['shuffleWriteBytes']:>8,} | "
              f"shuffle read={s['shuffleReadBytes']:>8,} | {s['name'][:40]}")
    n_jalan = sum(1 for s in baru if s["status"] == "COMPLETE")
    print(f"  (stage berstatus SKIPPED hanya catatan Spark bahwa hasil shuffle dipakai ulang; "
          f"yang benar-benar berjalan: {n_jalan})")
    ringkasan[nama] = (n_jalan, sum(s["inputBytes"] for s in baru))

print("\n" + "=" * 72)
print("  TABEL PERBANDINGAN (kueri yang sama)")
print("=" * 72)
print(f"  {'format':<10}{'stage berjalan':>16}{'byte dibaca':>16}")
for nama, (n, b) in ringkasan.items():
    print(f"  {nama:<10}{n:>16}{b:>16,}")
c, p = ringkasan["CSV"][1], ringkasan["PARQUET"][1]
if p:
    print(f"\n  Parquet membaca {c / p:.1f} kali lebih sedikit byte daripada CSV")

spark.stop()
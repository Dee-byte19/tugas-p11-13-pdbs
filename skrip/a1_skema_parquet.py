import os
import shutil

import os
os.chdir(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType,
                               StructField, StructType, TimestampType)

CSV = "data/sensor.csv"
PARQUET = "data/sensor_parquet"

spark = (SparkSession.builder.master("local[2]").appName("A1-Skema")
         .config("spark.sql.shuffle.partitions", "8")
         .config("spark.ui.showConsoleProgress", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

SKEMA = StructType([
    StructField("waktu",           TimestampType(), True),
    StructField("id_sensor",       StringType(), True),
    StructField("lokasi",          StringType(), True),
    StructField("suhu",            DoubleType(), True),
    StructField("kelembapan",      DoubleType(), True),
    StructField("cahaya",          IntegerType(), True),
    StructField("kelembapan_tanah",DoubleType(), True),
])

df = spark.read.csv(CSV, header=True, schema=SKEMA)

print("\n=== 1. printSchema ===")
df.printSchema()

print("=== 2. Jumlah null tiap kolom ===")
df.select([F.count(F.when(F.col(c).isNull(), c)).alias(c)
           for c in df.columns]).show()

print("=== 3. Nilai -999 pada suhu (bukan null, tapi data error sensor) ===")
print("jumlah suhu = -999 :", df.filter(F.col("suhu") == -999).count())

print("\n=== 4. Simpan ulang sebagai Parquet ===")
shutil.rmtree(PARQUET, ignore_errors=True)
df.write.mode("overwrite").parquet(PARQUET)


def ukuran(path):
    if os.path.isfile(path):
        return os.path.getsize(path)
    return sum(os.path.getsize(os.path.join(a, f))
               for a, _, berkas in os.walk(path) for f in berkas)


b_csv, b_par = ukuran(CSV), ukuran(PARQUET)
print(f"CSV     : {b_csv:,} byte ({b_csv / 1024 / 1024:.2f} MB)")
print(f"Parquet : {b_par:,} byte ({b_par / 1024 / 1024:.2f} MB)")
print(f"Parquet {b_csv / b_par:.1f} kali lebih kecil")

spark.stop()
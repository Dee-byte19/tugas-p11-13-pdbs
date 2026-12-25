import os
os.chdir(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.master("local[2]").appName("A2-Pertanyaan")
         .config("spark.sql.shuffle.partitions", "8")
         .config("spark.ui.showConsoleProgress", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

mentah = spark.read.parquet("data/sensor_parquet")
bersih = mentah.filter("suhu IS NOT NULL AND suhu > -900")
print("baris mentah :", mentah.count())
print("baris bersih :", bersih.count())

# ===== P1: persen waktu suhu > 32 C, per lokasi per hari =====
print("\n=== P1 (DataFrame API) ===")
p1_api = (bersih
          .withColumn("hari", F.to_date("waktu"))
          .groupBy("lokasi", "hari")
          .agg(F.count("*").alias("total"),
               F.sum(F.when(F.col("suhu") > 32, 1).otherwise(0)).alias("panas"))
          .withColumn("persen_panas", F.round(F.col("panas") / F.col("total") * 100, 2))
          .orderBy("lokasi", "hari"))
p1_api.show(15, truncate=False)

print("=== P1 ringkasan per lokasi (semua hari) ===")
(bersih.groupBy("lokasi")
       .agg(F.round(F.sum(F.when(F.col("suhu") > 32, 1).otherwise(0)) / F.count("*") * 100, 2)
            .alias("persen_panas"))
       .orderBy(F.desc("persen_panas")).show())

print("=== P1 ditulis ulang sebagai SQL ===")
bersih.createOrReplaceTempView("sensor_bersih")
p1_sql = spark.sql("""
    SELECT lokasi,
           to_date(waktu) AS hari,
           COUNT(*) AS total,
           SUM(CASE WHEN suhu > 32 THEN 1 ELSE 0 END) AS panas,
           ROUND(SUM(CASE WHEN suhu > 32 THEN 1 ELSE 0 END) / COUNT(*) * 100, 2) AS persen_panas
    FROM sensor_bersih
    GROUP BY lokasi, to_date(waktu)
    ORDER BY lokasi, hari
""")
p1_sql.show(15, truncate=False)
sama = [tuple(r) for r in p1_api.collect()] == [tuple(r) for r in p1_sql.collect()]
print("Hasil API dan SQL identik :", sama)

# ===== P2: korelasi suhu dengan kelembapan dan cahaya =====
print("\n=== P2: korelasi (Pearson) ===")
bersih.select(F.round(F.corr("suhu", "kelembapan"), 4).alias("suhu_vs_kelembapan"),
              F.round(F.corr("suhu", "cahaya"), 4).alias("suhu_vs_cahaya")).show()
print("=== P2 per lokasi ===")
(bersih.groupBy("lokasi")
       .agg(F.round(F.corr("suhu", "kelembapan"), 4).alias("suhu_vs_kelembapan"),
            F.round(F.corr("suhu", "cahaya"), 4).alias("suhu_vs_cahaya"))
       .orderBy("lokasi").show())

# ===== P3: sebaran data rusak (pakai data MENTAH) =====
print("\n=== P3: data rusak per sensor ===")
p3 = (mentah.groupBy("lokasi", "id_sensor")
            .agg(F.count("*").alias("total"),
                 F.sum(F.when(F.col("suhu").isNull(), 1).otherwise(0)).alias("null"),
                 F.sum(F.when(F.col("suhu") == -999, 1).otherwise(0)).alias("minus_999"))
            .withColumn("rusak", F.col("null") + F.col("minus_999"))
            .withColumn("persen_rusak", F.round(F.col("rusak") / F.col("total") * 100, 3))
            .orderBy(F.desc("persen_rusak")))
p3.show(20, truncate=False)

print("=== P3 per lokasi ===")
(p3.groupBy("lokasi")
   .agg(F.sum("total").alias("total"), F.sum("rusak").alias("rusak"))
   .withColumn("persen_rusak", F.round(F.col("rusak") / F.col("total") * 100, 3))
   .orderBy(F.desc("persen_rusak")).show())

print("=== P3 sebaran antarsensor ===")
p3.agg(F.min("persen_rusak").alias("terendah"), F.max("persen_rusak").alias("tertinggi"),
       F.round(F.avg("persen_rusak"), 3).alias("rerata")).show()

spark.stop()
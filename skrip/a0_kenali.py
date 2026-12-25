from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.master("local[2]").appName("A0-Kenali")
         .config("spark.sql.shuffle.partitions", "8")
         .config("spark.ui.showConsoleProgress", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

df = spark.read.csv("data/sensor.csv", header=True, inferSchema=True)

print("\n=== 1. Tebakan Spark atas tipe tiap kolom ===")
df.printSchema()

print("=== 2. Lima baris pertama ===")
df.show(5, truncate=False)

print("=== 3. Ringkasan angka (min, max, rata-rata) ===")
df.select("suhu", "kelembapan", "cahaya", "kelembapan_tanah").summary(
    "count", "min", "max", "mean").show()

print("=== 4. Seberapa kotor kolom suhu? ===")
df.select(
    F.count("*").alias("total_baris"),
    F.count(F.when(F.col("suhu").isNull(), 1)).alias("suhu_kosong"),
    F.count(F.when(F.col("suhu") == -999, 1)).alias("suhu_minus_999"),
).show()

print("=== 5. Nilai berbeda pada kolom kategori ===")
df.select("lokasi").distinct().orderBy("lokasi").show()
print("jumlah id_sensor berbeda:", df.select("id_sensor").distinct().count())

spark.stop()
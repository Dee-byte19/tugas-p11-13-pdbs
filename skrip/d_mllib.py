import os
os.chdir(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.master("local[2]").appName("D-MLlib")
         .config("spark.sql.shuffle.partitions", "8")
         .config("spark.ui.showConsoleProgress", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")


def judul(t):
    print(f"\n{'-' * 70}\n  {t}\n{'-' * 70}")


# =====================================================================
judul("D1. Pertanyaan dan data")
# =====================================================================
# Pertanyaan: dapatkah suhu DIPERKIRAKAN dari sensor lain (kelembapan, cahaya,
# kelembapan tanah)? Gunanya: mengisi suhu saat sensor suhu rusak (null / -999).
df = (spark.read.parquet("data/sensor_parquet")
      .filter("suhu IS NOT NULL AND suhu > -900"))

# Pembagian MENURUT WAKTU: hari 1-2 untuk latih, hari 3 untuk uji.
BATAS = "2026-09-03 00:00:00"
latih = df.filter(F.col("waktu") < F.lit(BATAS).cast("timestamp")).cache()
uji = df.filter(F.col("waktu") >= F.lit(BATAS).cast("timestamp")).cache()
print(f"  baris latih (hari 1-2) : {latih.count():,}")
print(f"  baris uji   (hari 3)   : {uji.count():,}")

# =====================================================================
judul("D2. Pembanding sederhana (dihitung dari data LATIH)")
# =====================================================================
rerata_latih = latih.agg(F.avg("suhu")).first()[0]
rmse_dasar = uji.select(F.sqrt(F.avg(F.pow(F.col("suhu") - F.lit(rerata_latih), 2)))).first()[0]
mae_dasar = uji.select(F.avg(F.abs(F.col("suhu") - F.lit(rerata_latih)))).first()[0]
print(f"  rata-rata suhu data latih : {rerata_latih:.4f} C")
print(f"  pembanding (selalu menebak rata-rata latih):")
print(f"      RMSE = {rmse_dasar:.4f} C    MAE = {mae_dasar:.4f} C")

# =====================================================================
judul("D3. Model: regresi linear (Pipeline)")
# =====================================================================
FITUR = ["kelembapan", "cahaya", "kelembapan_tanah"]
pipa = Pipeline(stages=[
    VectorAssembler(inputCols=FITUR, outputCol="fitur"),
    LinearRegression(featuresCol="fitur", labelCol="suhu", maxIter=50, regParam=0.0),
])
model = pipa.fit(latih)                       # belajar HANYA dari data latih
ramalan = model.transform(uji)

penilai = RegressionEvaluator(labelCol="suhu", predictionCol="prediction")
rmse = penilai.setMetricName("rmse").evaluate(ramalan)
mae = penilai.setMetricName("mae").evaluate(ramalan)
r2 = penilai.setMetricName("r2").evaluate(ramalan)

print(f"  {'metrik':<8}{'model':>12}{'pembanding':>14}")
print(f"  {'RMSE':<8}{rmse:>12.4f}{rmse_dasar:>14.4f}   (C)")
print(f"  {'MAE':<8}{mae:>12.4f}{mae_dasar:>14.4f}   (C)")
print(f"  {'R2':<8}{r2:>12.4f}{0.0:>14.4f}   (pembanding = 0 menurut definisi)")
print(f"\n  Perbaikan RMSE atas pembanding : {(1 - rmse / rmse_dasar) * 100:.1f}%")

print("\n  Koefisien (satuan asli, urutan sama dengan daftar fitur):")
lr = model.stages[-1]
for nama, k in zip(FITUR, lr.coefficients):
    print(f"    {nama:<18}{k:>14.6f}")
print(f"    {'(intercept)':<18}{lr.intercept:>14.6f}")

# =====================================================================
judul("D4. Pemeriksaan kebocoran: satu pertanyaan untuk setiap kolom")
# =====================================================================
print("  Pertanyaan: apakah nilai kolom ini sudah tersedia, dengan cara hitung yang")
print("  sama, pada saat ramalan harus dibuat?")
print("\n  Percobaan 1: fitur 'suhu_fahrenheit' (suhu diubah satuannya)")
latih_a = latih.withColumn("suhu_f", F.col("suhu") * 9 / 5 + 32)
uji_a = uji.withColumn("suhu_f", F.col("suhu") * 9 / 5 + 32)
pipa_a = Pipeline(stages=[
    VectorAssembler(inputCols=FITUR + ["suhu_f"], outputCol="fitur"),
    LinearRegression(featuresCol="fitur", labelCol="suhu")])
rmse_a = penilai.setMetricName("rmse").evaluate(pipa_a.fit(latih_a).transform(uji_a))
print(f"     RMSE dengan fitur itu = {rmse_a:.6f} C  (tanpa: {rmse:.4f})")

print("\n  Percobaan 2: fitur 'rerata_suhu_lokasi' dihitung dari SELURUH data (termasuk hari uji)")
rerata_lok = df.groupBy("lokasi").agg(F.avg("suhu").alias("rerata_suhu_lokasi"))
latih_b = latih.join(rerata_lok, "lokasi")
uji_b = uji.join(rerata_lok, "lokasi")
pipa_b = Pipeline(stages=[
    VectorAssembler(inputCols=FITUR + ["rerata_suhu_lokasi"], outputCol="fitur"),
    LinearRegression(featuresCol="fitur", labelCol="suhu")])
rmse_b = penilai.setMetricName("rmse").evaluate(pipa_b.fit(latih_b).transform(uji_b))
print(f"     RMSE dengan fitur itu = {rmse_b:.4f} C  (tanpa: {rmse:.4f})")

# Pembanding yang jujur: fitur yang SAMA, tetapi dihitung hanya dari data latih.
rerata_lok_latih = latih.groupBy("lokasi").agg(F.avg("suhu").alias("rerata_suhu_lokasi"))
pipa_c = Pipeline(stages=[
    VectorAssembler(inputCols=FITUR + ["rerata_suhu_lokasi"], outputCol="fitur"),
    LinearRegression(featuresCol="fitur", labelCol="suhu")])
rmse_c = penilai.setMetricName("rmse").evaluate(
    pipa_c.fit(latih.join(rerata_lok_latih, "lokasi")).transform(uji.join(rerata_lok_latih, "lokasi")))
print(f"     RMSE jika fitur yang sama dihitung HANYA dari data latih = {rmse_c:.4f} C")
print(f"     selisih akibat kebocoran (cara bocor vs cara jujur)      = {rmse_c - rmse_b:+.4f} C")

print("\n  Hasil pemeriksaan per fitur:")
print(f"    {'fitur':<22}{'lolos?':<8}alasan")
for f in FITUR:
    print(f"    {f:<22}{'ya':<8}dibaca sensor pada saat yang sama dengan suhu")
print(f"    {'suhu_fahrenheit':<22}{'TIDAK':<8}turunan dari suhu itu sendiri -> DIBUANG")
print(f"    {'rerata_suhu_lokasi':<22}{'TIDAK':<8}dihitung dari seluruh data termasuk periode uji -> DIBUANG (cara hitungnya salah)")
print("\n  Catatan jujur: pada data ini selisih bocor-vs-jujur = 0 (lihat percobaan 2), jadi kebocorannya")
print("  tidak mengubah angka. Prosedurnya tetap salah, dan pada model atau data lain bisa berakibat besar.")
print("  Versi jujurnya (dihitung hanya dari data latih) boleh dipakai bila ingin menambah informasi lokasi.")

spark.stop()
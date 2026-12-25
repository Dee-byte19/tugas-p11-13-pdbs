import os
os.chdir(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

import shutil
import threading
import time

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType,
                               StructField, StructType, TimestampType)

CSV = "data/sensor.csv"
MASUK = "data/masuk"            # folder yang dipantau readStream
POTONGAN = "data/potongan"      # potongan siap kirim
CHECKPOINT = "data/checkpoint"

SKEMA = StructType([
    StructField("waktu",            TimestampType(), True),
    StructField("id_sensor",        StringType(), True),
    StructField("lokasi",           StringType(), True),
    StructField("suhu",             DoubleType(), True),
    StructField("kelembapan",       DoubleType(), True),
    StructField("cahaya",           IntegerType(), True),
    StructField("kelembapan_tanah", DoubleType(), True),
])

spark = (SparkSession.builder.master("local[2]").appName("C-Streaming")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.ui.showConsoleProgress", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")


def judul(t):
    print(f"\n{'-' * 70}\n  {t}\n{'-' * 70}")


def siapkan_potongan(jumlah=6, baris=6000, mulai_baris=72001):
    """Memecah sensor.csv jadi potongan berkepala. mulai_baris=72001 = hari 1 pukul 10:00."""
    shutil.rmtree(POTONGAN, ignore_errors=True)
    os.makedirs(POTONGAN, exist_ok=True)
    with open(CSV) as f:
        kepala = f.readline().rstrip("\n")
        for _ in range(mulai_baris - 1):
            f.readline()
        for i in range(jumlah):
            isi = [f.readline() for _ in range(baris)]
            with open(os.path.join(POTONGAN, f"bagian-{i:02d}.csv"), "w") as k:
                k.write(kepala + "\n")
                k.writelines(isi)
    print(f"  {jumlah} potongan x {baris:,} baris disiapkan di {POTONGAN}")


def kosongkan(folder):
    shutil.rmtree(folder, ignore_errors=True)
    os.makedirs(folder, exist_ok=True)


def umpan(urutan, jeda, mulai_setelah=2.0):
    def kerja():
        time.sleep(mulai_setelah)
        for nama in urutan:
            shutil.copy(os.path.join(POTONGAN, nama), os.path.join(MASUK, nama))
            print(f"    >> terkirim: {nama}")
            time.sleep(jeda)
    t = threading.Thread(target=kerja, daemon=True)
    t.start()
    return t


def baca_aliran():
    return (spark.readStream.schema(SKEMA).option("header", True)
            .option("maxFilesPerTrigger", 1).csv(MASUK))


def persen_panas(df, lebar="1 hour"):
    """Analisis P1 dari Bagian A, kini per jendela waktu."""
    return (df.filter("suhu IS NOT NULL AND suhu > -900")
              .groupBy(F.window("waktu", lebar), "lokasi")
              .agg(F.count("*").alias("total"),
                   F.sum(F.when(F.col("suhu") > 32, 1).otherwise(0)).alias("panas"))
              .withColumn("persen_panas", F.round(F.col("panas") / F.col("total") * 100, 2)))


NAMA = [f"bagian-{i:02d}.csv" for i in range(6)]

# =====================================================================
judul("C1. Aliran bertahap: persen waktu suhu > 32 C per lokasi per jam")
# =====================================================================
siapkan_potongan()
kosongkan(MASUK)
shutil.rmtree(CHECKPOINT, ignore_errors=True)

hasil = persen_panas(baca_aliran()).select(
    F.date_format("window.start", "HH:mm").alias("mulai"),
    "lokasi", "total", "panas", "persen_panas")

kueri = (hasil.writeStream
         .outputMode("update")            # hanya baris yang berubah pada batch itu
         .format("console")
         .option("truncate", False)
         .option("numRows", 12)
         .option("checkpointLocation", CHECKPOINT)
         .trigger(processingTime="2 seconds")
         .start())
umpan(NAMA, jeda=5.0)
time.sleep(2 + 5 * len(NAMA) + 4)
kueri.stop()
print("  (kueri C1 dihentikan)")

# =====================================================================
judul("C2. Watermark: data terlambat diterima atau dibuang?")
# =====================================================================
# Potongan pertama (waktu paling awal) dikirim lagi PALING AKHIR, meniru data telat.
shutil.copy(os.path.join(POTONGAN, "bagian-00.csv"), os.path.join(POTONGAN, "zz-terlambat.csv"))
URUTAN2 = NAMA[:5] + ["zz-terlambat.csv"]


def jalankan(pakai_watermark):
    kosongkan(MASUK)
    aliran = baca_aliran().filter("suhu IS NOT NULL AND suhu > -900").filter("lokasi = 'GH-A'")
    if pakai_watermark:
        aliran = aliran.withWatermark("waktu", "10 minutes")
    agregat = aliran.groupBy(F.window("waktu", "1 hour")).agg(F.count("*").alias("baris"))
    simpan = {}

    def tampung(df, batch_id):
        for b in df.collect():
            simpan[b["window"]["start"].strftime("%H:%M")] = b["baris"]

    q = (agregat.writeStream.outputMode("update").foreachBatch(tampung)
         .trigger(processingTime="2 seconds").start())
    for nama in URUTAN2:
        shutil.copy(os.path.join(POTONGAN, nama), os.path.join(MASUK, nama))
        time.sleep(4)
    time.sleep(5)
    dibuang = sum(so.get("numRowsDroppedByWatermark", 0)
                  for p in q.recentProgress for so in p.get("stateOperators", []))
    q.stop()
    return simpan, dibuang


dengan, buang_dengan = jalankan(True)
tanpa, buang_tanpa = jalankan(False)
jendela_awal = min(tanpa)
print(f"\n  {'':44s}{'dengan':>10s}{'tanpa':>10s}")
print(f"  {'baris pada jendela ' + jendela_awal + ' (GH-A) setelah data telat':44s}"
      f"{dengan.get(jendela_awal, '-'):>10}{tanpa.get(jendela_awal, '-'):>10}")
print(f"  {'jendela dibuang oleh watermark':44s}{buang_dengan:>10}{buang_tanpa:>10}")
print(f"  {'jumlah jendela yang disimpan':44s}{len(dengan):>10}{len(tanpa):>10}")

# =====================================================================
judul("C3. Batch (Bagian A) vs stream: pertanyaan dan data yang sama")
# =====================================================================
kosongkan(MASUK)
for nama in NAMA:
    shutil.copy(os.path.join(POTONGAN, nama), os.path.join(MASUK, nama))

batch = persen_panas(spark.read.schema(SKEMA).option("header", True).csv(MASUK))
h_batch = {(b["window"]["start"], b["lokasi"]): (b["total"], b["panas"], b["persen_panas"])
           for b in batch.collect()}

q = (persen_panas(spark.readStream.schema(SKEMA).option("header", True).csv(MASUK))
     .writeStream.outputMode("complete").format("memory").queryName("hasil_stream")
     .trigger(availableNow=True).start())
q.awaitTermination()
h_stream = {(b["window"]["start"], b["lokasi"]): (b["total"], b["panas"], b["persen_panas"])
            for b in spark.sql("SELECT * FROM hasil_stream").collect()}

beda = [k for k in h_batch if k in h_stream and h_batch[k] != h_stream[k]]
print(f"  baris hasil batch   : {len(h_batch)}")
print(f"  baris hasil stream  : {len(h_stream)}")
print(f"  himpunan kunci sama : {set(h_batch) == set(h_stream)}")
print(f"  baris yang nilainya beda : {len(beda)}")

spark.stop()
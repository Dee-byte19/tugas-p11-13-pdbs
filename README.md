# Tugas Blok Pertemuan 11-13: Pengelolaan Data Berskala Besar

Nama: Deaz Anizar July Salsabila | NIM: 126103035

## Cara menjalankan (Windows, PowerShell)
Kebutuhan: Java 21, Python 3, `python -m pip install pyspark numpy`,
winutils di C:\hadoop\bin dengan HADOOP_HOME=C:\hadoop.

```
mkdir data
python buat_sensor_csv.py --sensor 20 --hari 3 --seed 3035 --output data\sensor.csv
python skrip\a1_skema_parquet.py
python skrip\a2_pertanyaan.py
python skrip\b_rencana.py
python skrip\c_streaming.py
python skrip\d_mllib.py
python skrip\e_perbandingan.py

```

Data dibuat ulang dengan seed 3035 (tidak ikut di repositori).
buat_sensor_csv.py berasal dari paket dosen.

## Isi
- skrip/ : kode Bagian A sampai E
- CATATAN_AI.md : catatan penggunaan AI

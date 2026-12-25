"""
Pembuat dataset sensor greenhouse sintetis untuk praktik Big Data.

Contoh pemakaian:
    python3 buat_sensor_csv.py                       # ~200 MB (bawaan)
    python3 buat_sensor_csv.py --ukuran-mb 300       # ~300 MB
    python3 buat_sensor_csv.py --sensor 100 --hari 3 # berdasarkan jumlah sensor dan hari

Kolom: waktu, id_sensor, lokasi, suhu, kelembapan, cahaya, kelembapan_tanah
Sekitar 0,5% baris sengaja dibuat bermasalah (nilai kosong atau tidak wajar)
untuk latihan kualitas data (Veracity).
"""
import argparse
import csv
import math
import random
from datetime import datetime, timedelta

BYTES_PER_BARIS = 52  # perkiraan rata-rata ukuran satu baris


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--output", default="sensor.csv")
    p.add_argument("--ukuran-mb", type=float, default=200, help="perkiraan ukuran file")
    p.add_argument("--sensor", type=int, default=50, help="jumlah sensor")
    p.add_argument("--interval", type=int, default=10, help="detik antarpembacaan")
    p.add_argument("--hari", type=float, default=None, help="durasi data (mengabaikan --ukuran-mb)")
    p.add_argument("--mulai", default="2026-09-01 00:00:00")
    p.add_argument("--seed", type=int, default=42)
    a = p.parse_args()

    random.seed(a.seed)
    if a.hari is not None:
        langkah = int(a.hari * 86400 / a.interval)
    else:
        langkah = int(a.ukuran_mb * 1024 * 1024 / BYTES_PER_BARIS / a.sensor)

    mulai = datetime.strptime(a.mulai, "%Y-%m-%d %H:%M:%S")
    lokasi = ["GH-A", "GH-B", "GH-C", "GH-D", "GH-E"]
    sensor = [(f"S{i+1:03d}", lokasi[i % len(lokasi)], random.uniform(-1, 1)) for i in range(a.sensor)]

    with open(a.output, "w", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["waktu", "id_sensor", "lokasi", "suhu", "kelembapan", "cahaya", "kelembapan_tanah"])
        for t in range(langkah):
            waktu = mulai + timedelta(seconds=t * a.interval)
            jam = waktu.hour + waktu.minute / 60
            siang = max(0.0, math.sin((jam - 6) / 12 * math.pi))  # 0 malam, 1 tengah hari
            ts = waktu.strftime("%Y-%m-%d %H:%M:%S")
            for sid, lok, offset in sensor:
                suhu = 23 + 9 * siang + offset + random.gauss(0, 0.4)
                rh = 88 - 25 * siang - offset + random.gauss(0, 1.5)
                cahaya = 45000 * siang + random.gauss(0, 800) if siang > 0 else random.uniform(0, 20)
                tanah = 35 + 10 * math.cos(t * a.interval / 43200 * math.pi) + random.gauss(0, 1)
                baris = [ts, sid, lok, f"{suhu:.2f}", f"{rh:.2f}", f"{max(cahaya, 0):.0f}", f"{tanah:.2f}"]
                r = random.random()
                if r < 0.003:
                    baris[3] = ""            # data hilang
                elif r < 0.005:
                    baris[3] = "-999.00"     # nilai error sensor
                w.writerow(baris)

    print(f"Selesai: {a.output} ({langkah * a.sensor:,} baris)")


if __name__ == "__main__":
    main()

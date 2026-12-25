A0: Skrip pengenalan data dibantu Claude. Diverifikasi dengan menjalankan sendiri dan membandingkan keluaran dengan isi sensor.csv.

Tiga sebab untuk pembahasan byte Bagian B:
CSV: Batched: false, berkas dibaca seluruhnya (27,15 MB dibaca dari berkas 27,04 MB) dan diurai baris demi baris.
Parquet: Batched: true, menyimpan per kolom, jadi hanya kolom lokasi dan suhu yang disentuh. Dari berkas 3,73 MB, yang dibaca sekitar 4,4%-nya.


# Bagian C: Skrip

Tafsiran C
C1: Batch 0 baru memuat jendela 10:00. Di Batch 1 muncul jendela 11:00, dan jendela 10:00 ikut diperbarui (GH-A dari 16,79% jadi 20,28%). Ini bukti aliran bertahap, karena angkanya berubah seiring data baru datang. Terlihat juga pola: persen panas memuncak di jendela 11:00–12:00, lalu turun tajam jadi hampir nol di 14:00.
C2: Tanpa watermark, data telat ikut dihitung dan jendela 10:00 membengkak dari 1.430 jadi 2.621 (data yang sama terhitung dua kali). Dengan watermark 10 menit, data telat dibuang karena jendelanya sudah ditutup. Metrik numRowsDroppedByWatermark = 1 menghitung jendela hasil agregasi, bukan baris mentah. Kehilangan datanya terlihat di perbandingan 1.430 vs 2.621.
C3: Hasil batch dan stream identik, dan itu jaminan rancangan Structured Streaming. Beda hasilnya baru muncul di C2, penyebabnya watermark, bukan kesalahan hitung.

# Bagian D: Skrip
Tafsiran D
Model vs pembanding: RMSE 0,6258 °C melawan 3,5270 °C untuk pembanding (selalu menebak rata-rata latih 25,89 °C). MAE 0,5053 °C, jadi tebakan model rata-rata meleset sekitar setengah derajat. R² 0,9685.
"perbaikan 82,3%". Persen itu bergantung pada pembandingnya. Di sini aman dibaca karena hari uji memuat siklus siang-malam utuh, sehingga simpangan baku hari uji (3,527) sama dengan RMSE pembanding, dan R² konsisten dengan persen perbaikan.
Metrik utama: RMSE, karena satuannya °C dan langsung bisa dibaca pengelola. MAE dan R² pelengkap.
Koefisien bukan sebab-akibat. Kelembapan -0,109 (naik 1 poin, suhu turun 0,109 °C) dan cahaya +0,000139 per lux. Cahaya kelihatan kecil karena satuannya besar (naik puluhan ribu lux dari pagi ke siang). Hubungannya lewat sebab ketiga: siang-malam.
Kebocoran: percobaan 1 menghasilkan RMSE 0,000000, mustahil benar, tanda fitur itu turunan label. Percobaan 2 selisih bocor-vs-jujur +0,0000: angkanya nggak berubah, tapi prosedurnya tetap salah. RMSE membaik ke 0,5927 karena fitur lokasi memang membawa informasi, dan itu sah kalau dihitung dari data latih saja.
Kenapa linear sudah cukup: hubungan di data ini hampir garis lurus. Jangan klaim ini berlaku di greenhouse nyata.
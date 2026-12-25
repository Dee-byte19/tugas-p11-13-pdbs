# Catatan Penggunaan AI (Claude)

### 1. Pengaturan Lingkungan (A0–A1)
AI membantu memberikan panduan langkah-langkah dan kerangka skrip untuk menyiapkan lingkungan kerja. Saya melakukan sendiri proses instalasi dan pengujiannya. Hasil yang diperoleh, seperti 1.574 data null, 1.016 data bernilai −999, dan ukuran file 7,2 kali, sudah sesuai dengan hasil pengujian yang dilakukan.

### 2. Analisis Data (A2 / P1–P3)
AI membantu menyusun kerangka skrip, memperbaiki angka pembahasan, dan memberikan arahan dalam proses analisis data. Saya menjalankan skrip tersebut dan memeriksa kembali hasilnya dengan membandingkan hasil API dan SQL. Untuk P3, saya menghitung ulang persentase data rusak menggunakan perhitungan 2.590 / 518.400 = 0,50%, bukan 0,505%.

### 3. Bagian B
AI membantu membuat kerangka skrip `b_rencana.py` dan memberikan panduan untuk membaca rencana fisik Spark. Saya memeriksa sendiri hasilnya dengan melihat bagian PushedFilters, ReadSchema, dan Exchange untuk memastikan bahwa penjelasan yang dibuat sesuai dengan keluaran Spark.

### 4. Bagian C
AI membantu menyusun kerangka skrip untuk pengujian streaming. Saya memeriksa tiga batch yang dijalankan secara berurutan untuk melihat perubahan jumlah data. Selain itu, saya membandingkan hasil C3 dan memastikan bahwa kedua metode menghasilkan 25 baris dengan tidak ada perbedaan data.

### 5. Bagian D
AI membantu menyusun kerangka skrip MLlib dan memberikan arahan untuk melakukan pengujian model. Saya memeriksa kembali metrik hasil pengujian dari keluaran program dan memastikan bahwa fitur yang mengalami kebocoran data sudah dihilangkan.

### 6. Bagian E
AI membantu menyusun kerangka skrip, memberikan rekomendasi. Saya mencocokkan kembali angka-angka yang digunakan dengan keluaran terminal. Untuk perbandingan dengan UTS, saya menggunakan hasil dari laporan UTS yang saya kerjakan sendiri.

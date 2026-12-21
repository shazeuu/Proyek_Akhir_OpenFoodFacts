# Rancangan Proyek Akhir Big Data

**Tahap 01 — Tetapkan rancangan dan bagi peran**

**Judul proyek**  
Evaluasi Kinerja PySpark pada Agregasi Kandungan Gula Produk Pangan dan Perbandingan CSV vs Parquet dalam Studi Distributed Computing

## Status proyek

| Tahap | Status | Bukti |
| --- | --- | --- |
| 01 · Rancangan dan pembagian peran | Dokumentasi selesai | Skenario uji, metrik, dan pembagian peran tercatat di README ini. |
| 02 · Lingkungan PySpark lokal | Terverifikasi | [Notebook proyek](Proyek_Open_Food_Facts.ipynb) menyimpan hasil uji Spark `local[2]` dengan 5 baris dan total 15, lalu sesi ditutup. |
| 03 · Penyiapan data mentah | Terverifikasi | [Ringkasan skenario](data/manifest/skenario.csv) mencatat 24 potongan JSONL dan total 5.999.717.411 byte pada input terbesar. |
| 04 · Pemeriksaan dan penyaringan data | Terverifikasi | [Notebook proyek](Proyek_Open_Food_Facts.ipynb) mencatat 1.000 rekaman sebelum penyaringan, 29 rekaman lolos, dan 30 baris produk-kategori. |
| 05 · Validasi agregasi gula | Terverifikasi | [Notebook proyek](Proyek_Open_Food_Facts.ipynb) mencatat 3 biskuit valid dengan rata-rata 8 g per 100 g pada `local[1]`, `local[2]`, dan `local[4]`. |
| 06A · Demo penggunaan cache RAM | Terverifikasi | [Bukti cache](hasil/tahap_06a_cache.json) mencatat 2 dari 2 partisi di RAM, sebesar 5.759 byte. |
| 06B · Benchmark utama | Terverifikasi | [Log benchmark](hasil/tahap_06b_benchmark.csv) mencatat 27 percobaan berhasil dengan hasil agregasi konsisten untuk setiap ukuran input. |
| 07 · Perbandingan CSV dan Parquet | Terverifikasi | [Ringkasan format](hasil/tahap_07_ringkasan.csv) mencatat 8 percobaan pada 9.814 baris yang identik dan ringkasan gula yang sama. |
| 08 · Susun hasil dan interpretasi | Terverifikasi | [Notebook proyek](Proyek_Open_Food_Facts.ipynb) menyimpan tabel gula, sembilan ringkasan benchmark, grafik median waktu, dan perbandingan CSV vs Parquet. |
| 09 - Dokumen laporan dan demo | Persiapan | [Naskah, panduan layar, dan format laporan](docs/tahap_09) tersedia. Laporan akhir, logbook, dan rekaman demo masih perlu dilengkapi. |

### Menjalankan ulang uji Tahap 02

Uji tersimpan memakai Python 3.11.16, Jupyter Notebook 7.6.5, PySpark 3.5.8, dan Eclipse Temurin JDK 17.0.21.1. Dependensi Python tercatat di [requirements.txt](requirements.txt).

1. Buka `Proyek_Open_Food_Facts.ipynb` dari folder proyek di VS Code. Letakkan JDK di `.venv/jdk-17/` agar sel pertama mengenalinya.
2. Pilih kernel `.venv/Scripts/python.exe`, restart kernel, lalu jalankan kedua sel dari atas.
3. Periksa bahwa hasilnya `Jumlah baris = 5, total = 15.` diikuti `Sesi Spark ditutup.` Simpan notebook dengan outputnya.

### Menyiapkan ulang data Tahap 03

Arsip Open Food Facts dikunci pada revisi `e584cac`. Simpan `openfoodfacts-products.jsonl.gz` di `data/sumber/`. Ukuran arsip, SHA-256 resmi dan lokal, serta dasar perkiraan tanggal unduh tercatat di [sumber.json](data/manifest/sumber.json). [Unduh arsip Open Food Facts pada revisi ini](https://huggingface.co/datasets/openfoodfacts/openfoodfacts-jsonl-export/resolve/e584cacb3c3f9246be8902a74ed257c5f3e40a19/openfoodfacts-products.jsonl.gz).

Untuk menyiapkan data dari salinan proyek yang folder `data/raw/`-nya belum terbentuk, jalankan dari PowerShell di folder proyek.

```powershell
& .\.venv\Scripts\python.exe .\src\siapkan_data.py
```

Skrip memverifikasi SHA-256 arsip, mengambil rekaman berurutan, lalu membentuk 24 potongan di `data/raw/` dengan target 250.000.000 byte per file. Baris yang melewati target masuk ke potongan berikutnya. Ukuran skenario dihitung dari total byte file JSONL yang tercantum dalam daftar input. Arsip dan potongan disimpan lokal, sementara daftar input dan ringkasan ukuran disimpan di `data/manifest/`.

| Skenario | Jumlah potongan | Ukuran aktual (byte) | Jumlah baris |
| --- | ---: | ---: | ---: |
| [1 GB](data/manifest/input_1gb.csv) | 4 | 999.947.818 | 42.811 |
| [3 GB](data/manifest/input_3gb.csv) | 12 | 2.999.883.083 | 128.724 |
| [6 GB](data/manifest/input_6gb.csv) | 24 | 5.999.717.411 | 262.507 |

Daftar 1 GB memuat potongan 001–004, daftar 3 GB memuat 001–012, dan daftar 6 GB memuat 001–024. Sebanyak 72 sampel dari baris pertama, tengah, dan terakhir setiap potongan berhasil dibaca sebagai objek JSON utuh.

### Menjalankan ulang Tahap 04

Di notebook proyek, gunakan kernel `.venv` dan jalankan kedua sel kode Tahap 04 secara berurutan. Sel pertama membuat sampel 1.000 baris dari `data/raw/openfoodfacts_001.jsonl` di `data/spark_tmp/tahap_04/` dan memeriksa skema, nilai gula, serta kategori. Sel kedua memakai [src/siapkan_analisis.py](src/siapkan_analisis.py) untuk menyaring sampel, menghitung jumlah rekaman yang lolos, dan menampilkan contoh DataFrame analisis.

Kategori yang dipakai adalah biskuit, sereal sarapan, dan cokelat. Produk bertag minuman, rekaman dengan indikasi satuan volume, basis gizi selain `100g`, dan satuan gula selain `g` dikeluarkan. Gula diterima pada rentang 0–100, termasuk nol. Tag target yang berulang pada rekaman yang sama dihitung sekali per kategori. Nilai `_100g` di Open Food Facts bisa merujuk pada 100 g atau 100 mL. [Dokumentasi Open Food Facts](https://github.com/openfoodfacts/openfoodfacts-server/blob/main/html/data-fields.txt).

Pada sampel, **29 dari 1.000 rekaman lolos** dan menghasilkan **30 baris produk-kategori**. Satu produk masuk ke dua kategori. Rinciannya 22 baris biskuit, 8 baris cokelat, dan 0 baris sereal sarapan. Satu rekaman sereal sarapan yang ditemukan saat audit tersaring karena kolom satuan gulanya kosong. Uji terpisah dengan data buatan mengonfirmasi bahwa gula nol lolos dan tag berulang dihitung sekali per kategori.

### Menjalankan ulang Tahap 05

Jalankan sel Tahap 05 di notebook dengan kernel `.venv` setelah sesi Spark sebelumnya ditutup. Sel membaca tujuh rekaman dari [data uji Tahap 05](data/uji/validasi_gula_tahap_05.jsonl). Fungsi penyaringan dan agregasi di [src/siapkan_analisis.py](src/siapkan_analisis.py) dijalankan pada sesi `local[1]`, `local[2]`, dan `local[4]` secara berurutan.

Hitungan manual memberi **3 produk biskuit valid dengan rata-rata (8 + 16 + 0) ÷ 3 = 8 g per 100 g**. Sel memeriksa keputusan penyaringan untuk ketujuh rekaman dan membandingkan jumlah produk serta rata-rata dengan hitungan manual pada setiap sesi. Tag biskuit berulang pada `UJI-01` dihitung sekali.

Hasil tersimpan di notebook. Ketiga konfigurasi menghasilkan **3 produk valid dan rata-rata 8 g per 100 g**, sesuai hitungan manual. Semua sesi Spark ditutup setelah pengujian.

### Menjalankan ulang Tahap 06A dan 06B

Bila bertanggung jawab atas tahap ini, dibantu Rahmat. Untuk mengulang seluruh rangkaian, jalankan dua perintah berikut secara berurutan dari PowerShell di folder proyek. Opsi `--tahan-detik 30` memberi waktu untuk membuka tab **Storage** pada URL Spark UI yang tercetak sebelum sesi demo ditutup.

```powershell
& .\.venv\Scripts\python.exe -m src.demo_cache --hasil hasil/ulang_tahap_06 --tahan-detik 30
if ($LASTEXITCODE -eq 0) {
    & .\.venv\Scripts\python.exe -m src.benchmark_utama --hasil hasil/ulang_tahap_06
}
```

**06A · Cache RAM.** Skrip membaca satu potongan JSONL berukuran 249.993.081 byte, menyaringnya dengan aturan Tahap 04, dan mengisi cache `MEMORY_ONLY` dengan aksi `count()`. Dari 348 baris produk-kategori, Spark UI menunjukkan **5.759 byte di RAM, 2 dari 2 partisi tersimpan, dan 0 byte cache di disk**. Sesi demo ditutup sebelum 06B. [Salinan tab Storage](hasil/tahap_06a_storage.html) · [Metrik cache](hasil/tahap_06a_cache.json).

**06B · Benchmark utama.** Skrip memakai manifest 1, 3, dan 6 GB serta fungsi penyaringan dan agregasi proyek. Untuk setiap ukuran, urutan thread per ronde adalah 1–2–4, 2–4–1, dan 4–1–2. Tiap percobaan berjalan dalam proses Spark baru. Pemanasan memakai `spark.range(1).count()` di luar timer. Cache sistem operasi berlangsung alami, termasuk akses potongan pertama saat demo 06A. RAM tersedia dicatat saat mulai dan disampel setiap 0,2 detik selama pengukuran. Durasi dimulai sebelum pembacaan JSONL dan berakhir saat tabel agregasi tersedia. Pengujian ini mengukur paralelisme lokal pada satu laptop. Pengaturan dan batas pengukuran tercatat di [protokol benchmark](hasil/tahap_06b_protokol.json).

| Skenario | Input aktual (byte) | Partisi input | Percobaan berhasil |
| --- | ---: | ---: | ---: |
| 1 GB | 999.947.818 | 8 | 9 |
| 3 GB | 2.999.883.083 | 24 | 9 |
| 6 GB | 5.999.717.411 | 48 | 9 |

Seluruh percobaan berhasil pada upaya pertama. Jumlah produk per kategori identik dan rata-rata gula konsisten pada setiap ukuran input, dengan toleransi perbandingan absolut `1e-9` dan relatif `1e-10`. RAM tersedia terendah yang tercatat adalah **2.468.687.872 byte**. Durasi, RAM, dan hasil agregasi setiap percobaan tercantum di [log benchmark](hasil/tahap_06b_benchmark.csv).

### Menjalankan ulang Tahap 07

Bila bertanggung jawab atas tahap ini, dibantu Rahmat. Uji kecil memakai 1.000 baris mentah dari potongan 001. Uji penuh mengambil baris yang lolos penyaringan dari skenario 6 GB sebelum agregasi. Kedua format berisi kolom `kode_produk` dan `kategori` bertipe string serta `gula_100g` bertipe double.

```powershell
& .\.venv\Scripts\python.exe -m src.bandingkan_format
```

Gunakan opsi `--uji-kecil` untuk menjalankan pemeriksaan kecil saja. Berkas CSV dan Parquet tanpa kompresi berada di `data/spark_tmp/tahap_07/kecil/` dan `data/spark_tmp/tahap_07/penuh/`. CSV ditulis dengan modul Python `csv`. [Penulis Parquet lokal](src/TulisParquetLokal.java) memakai pustaka Apache Parquet yang tersedia bersama PySpark karena penulisan melalui Hadoop memerlukan komponen native Windows di laptop ini.

Setiap format disiapkan dalam empat bagian dari baris yang sama. PySpark `local[4]` membaca dan mengagregasi setiap format empat kali. Urutan per putaran adalah CSV–Parquet, Parquet–CSV, CSV–Parquet, lalu Parquet–CSV. Timer dimulai sebelum pembacaan dan berhenti setelah agregasi terkumpul. Waktu penyiapan dicatat terpisah, dan cache sistem operasi mengikuti akses berkas sebelumnya. [Bukti penyiapan](hasil/tahap_07_penyiapan.json) · [Log percobaan](hasil/tahap_07_percobaan.csv) · [Ringkasan format](hasil/tahap_07_ringkasan.csv).

| Format tanpa kompresi | Baris produk-kategori | Ukuran total (byte) | Percobaan | Median (detik) |
| --- | ---: | ---: | ---: | ---: |
| CSV | 9.814 | 318.373 | 4 | 4,243 |
| Parquet | 9.814 | 199.973 | 4 | 4,760 |

Uji kecil memverifikasi 30 baris yang sama pada kedua format. Uji penuh memverifikasi seluruh 9.814 baris serta menghasilkan jumlah produk dan rata-rata gula yang sama per kategori pada kedelapan percobaan. Metadata setiap berkas Parquet menunjukkan codec `UNCOMPRESSED`.

### Tabel gula skenario 6 GB pada Tahap 08

Jalankan sel Poin 1 Tahap 08 di notebook untuk membuat ulang [tabel gula](hasil/tahap_08_tabel_gula.csv). Sel memeriksa sembilan hasil dari skenario 6 GB, lalu memakai pengulangan pertama pada `local[1]` sebagai rujukan. Tabel mencakup produk dalam potongan arsip **5.999.717.411 byte** yang lolos penyaringan Tahap 04. [Log Tahap 06B](hasil/tahap_06b_benchmark.csv).

### Merangkum benchmark dan format pada Tahap 08

Ama bertanggung jawab atas penyusunan hasil dan interpretasi. Jalankan dua sel kode Tahap 08 dengan kernel `.venv`. Sel kedua menggunakan [src/susun_hasil.py](src/susun_hasil.py) untuk membuat [tabel sembilan kombinasi](hasil/tahap_08_tabel_benchmark.csv), [grafik median waktu](hasil/tahap_08_grafik_median_waktu.png), dan tampilan [tabel CSV vs Parquet](hasil/tahap_07_ringkasan.csv). Angka tabel berasal dari [log Tahap 06B](hasil/tahap_06b_benchmark.csv) dan [log Tahap 07](hasil/tahap_07_percobaan.csv).

Pada input yang sama, kenaikan dari 1 ke 4 thread memberi percepatan **1,40× pada 1 GB**, **2,30× pada 3 GB**, dan **2,56× pada 6 GB**. Pada thread yang sama, median durasi meningkat seiring bertambahnya ukuran input dan jumlah partisi. Penjelasan lengkap beserta angka RAM tersedia dan konteks perbandingan format tercatat di [notebook proyek](Proyek_Open_Food_Facts.ipynb).

### Persiapan Tahap 09

- [Naskah narasi demo revisi](docs/tahap_09/Naskah_Narasi_Demo_Open_Food_Facts_Revisi.pdf)
- [Panduan tampilan layar](docs/tahap_09/Panduan_Layar_Rekaman_Demo_Open_Food_Facts.pdf)
- [Format laporan akhir](docs/tahap_09/Format_Laporan_Akhir_Open_Food_Facts.pdf)

Laporan akhir, logbook, dan rekaman demo masih perlu dilengkapi.

## Pertanyaan dan hasil pengolahan

Bagaimana waktu eksekusi PySpark berubah saat ukuran data bertambah dari sekitar 1 GB ke 3 GB dan 6 GB, serta saat jumlah thread ditingkatkan dari 1 ke 2 dan 4?

Pakai dataset **Open Food Facts** berformat JSONL. Pada setiap percobaan, PySpark membaca berkas, menyaring produk, lalu menghitung jumlah produk valid dan rata-rata gula per 100 g untuk setiap kategori makanan yang dipilih. Nilai gula harus berupa angka dalam rentang 0–100 g per 100 g produk, termasuk kedua batasnya.

Tabel kandungan gula akhir memakai hasil skenario terbesar. Untuk input yang sama, jumlah produk valid dan rata-rata gulanya harus konsisten pada semua pengaturan thread.

## Rancangan pengujian

| Bagian | Rencana |
| --- | --- |
| Ukuran data mentah | Sekitar 1, 3, dan 6 GB. Catat ukuran input yang benar-benar dibaca. |
| Thread PySpark | 1, 2, dan 4 thread pada satu laptop. |
| Pengulangan | Tiga kali untuk masing-masing dari sembilan kombinasi, dengan total 27 percobaan utama. |
| Yang dijaga sama | Laptop, drive, versi perangkat lunak, operasi pengolahan, dan pengaturan partisi. Input juga dijaga sama ketika hanya jumlah thread yang diubah. |
| Yang dicatat | Ukuran input, jumlah thread, nomor pengulangan, durasi, dan RAM tersedia sebelum serta saat uji. |
| Waktu yang diukur | Dari PySpark mulai membaca data sampai tabel agregasi tersedia. Gunakan median tiga durasi pada tiap kombinasi. |
| Uji tambahan | Bandingkan ukuran file dan median waktu baca hingga agregasi CSV dan Parquet. Pakai baris hasil penyaringan yang sama dan periksa kesamaan hasilnya. |

**Perangkat benchmark**  
ASUS Zenbook 14 dengan RAM 16 GB dan 16 prosesor logis. Gunakan laptop yang sama untuk semua pengujian. Catat versi Python, Java, dan PySpark yang benar-benar dipakai pada Tahap 02.

## Pembagian peran

Peran dibagi berdasarkan peminatan yang dicantumkan. Empat anggota dengan peminatan SC/SE masing-masing memegang koordinasi teknis, penyiapan data, pengolahan PySpark, atau analisis hasil.

| Anggota | Nama | Peminatan | Peran | Tanggung jawab |
| --- | --- | --- | --- | --- |
| 1 | Imam | SC/SE | Ketua dan koordinasi teknis | Mengatur jadwal dan pendaftaran tim, lalu mengoordinasikan pekerjaan dari penyiapan data hingga pengujian. |
| 2 | Rian | SC/SE | Penyiapan data | Menyiapkan input 1, 3, dan 6 GB, memeriksa struktur JSONL, serta mencatat ukuran aktual setiap input. |
| 3 | Rahmat | SC/SE | Pengolahan PySpark | Membuat penyaringan produk dan agregasi gula per kategori, lalu memvalidasi hasil hitung dengan data contoh. |
| 4 | Bila | SE/IoT | Benchmark dan pemantauan | Menjalankan 27 percobaan utama dan uji CSV vs Parquet. Mencatat durasi, penggunaan RAM, dan pengaturan setiap percobaan. |
| 5 | Ama | SC/SE | Analisis hasil dan dokumentasi | Mengolah durasi menjadi median, memeriksa konsistensi hasil, dan menyusun grafik serta laporan bersama tim. |

## Riwayat commit

Semua commit proyek dikirim dari satu akun GitHub. Awali judul commit dengan nama anggota yang mengerjakan perubahan, lalu tulis tahap dan hasil pekerjaannya dengan format `Nama Anggota - Tahap XX - Ringkasan Pekerjaan`.

- `Imam Fahlevi - Tahap 01 - Susun rancangan proyek dan pembagian peran`
- `Rahmat - Tahap 02 - Siapkan lingkungan dan verifikasi Spark lokal`

Awali setiap tahap di notebook dengan sel Markdown berisi judul, penanggung jawab, tujuan, cara menjalankan, dan hasil yang diharapkan. Untuk tahap yang dikerjakan di luar notebook, sertakan lokasi hasil dan fungsi singkat setiap folder atau berkas utama. Setelah satu tahap terverifikasi selesai, perbarui status dan langkah yang relevan di README. Masukkan pembaruan README, perubahan, dan bukti tahap itu dalam commit yang sama. Arsip sumber, potongan data mentah, lingkungan virtual, dan file sementara Spark tersimpan di perangkat.

## Jadwal internal

Deadline resmi disebut sekitar pertengahan Desember 2026. Tanggal di bawah adalah target kerja internal dan bisa disesuaikan setelah tanggal resmi diumumkan.

| Target | Pekerjaan |
| --- | --- |
| 1–3 Desember | Sepakati pembagian peran. Siapkan lingkungan PySpark dan mulai menyiapkan data. |
| 4–7 Desember | Selesaikan data input dan validasi hitungan dengan contoh kecil. |
| 8–11 Desember | Jalankan benchmark utama dan uji CSV vs Parquet. |
| 12–13 Desember | Susun tabel, grafik, laporan, dan demo. Gunakan 13 Desember sebagai target internal selesai. |

## Tolok ukur selesai

- Pertanyaan, hasil pengolahan, skenario, dan metrik uji sudah tertulis.
- Laptop benchmark sudah disepakati oleh tim.
- Kelima nama atau inisial sudah diisi dan setiap anggota tahu tanggung jawabnya.
- Pendaftaran kelompok mengikuti panduan kelas jika diperlukan.

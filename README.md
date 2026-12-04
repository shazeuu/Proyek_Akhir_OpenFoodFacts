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

Setelah satu tahap terverifikasi selesai, perbarui status dan langkah yang relevan di README. Masukkan pembaruan README, perubahan, dan bukti tahap itu dalam commit yang sama. Arsip sumber, potongan data mentah, lingkungan virtual, dan file sementara Spark tersimpan di perangkat.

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

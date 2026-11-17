# FASE 4: EKSPOR DATA, OPERASI COALESCE, DAN MANAJEMEN OUTPUT STORAGE
## Panduan Teknis Langkah-demi-Langkah (*Hands-On Runbook*)

---

### Ringkasan Fase 4
Fase ini berfokus pada **Output Storage Layer (Lapisan Penyimpanan Hasil Analisis)**. Setelah Apache Spark menyelesaikan pemrosesan paralel pada $\approx 9{,}71$ juta baris data di memori klaster, data hasil agregasi harus diekspor secara efisien agar siap dikonsumsi oleh aplikasi visualisasi *dashboard* Streamlit.

Pada fase ini, Anda akan mempelajari:
1. Landasan teoritis dan teknis penggunaan operasi **`coalesce(1)`** dibandingkan `repartition(1)`.
2. Strategi penyimpanan hibrida: Mengapa hasil analitik diekspor ke *Local Filesystem* (`file:///`) daripada tetap di HDFS.
3. Anatomi struktur berkas keluaran Spark (`part-00000-*.csv`, `_SUCCESS`, dan `.crc`).
4. Skrip utilitas audit data dan otomatisasi standardisasi berkas hasil.
5. Verifikasi integritas data hasil agregasi sebelum dihubungkan ke antarmuka Streamlit.

---

## 1. Landasan Teori: Mengapa Membutuhkan `coalesce(1)`?

Secara *default*, Apache Spark memproses data secara paralel di banyak partisi memori (misalnya 200 partisi). Ketika perintah ekspor `.write.csv()` dijalankan tanpa konsolidasi, Spark akan menghasilkan **200 berkas CSV terpisah** (`part-00000`, `part-00001`, dst.).

Hal ini menimbulkan masalah serius bagi aplikasi *dashboard* seperti Streamlit:
* Aplikasi visualisasi harus membaca ratusan pecahan berkas secara terpisah, yang memperlambat waktu pemuatan (*rendering latency*).
* Menghabiskan *file descriptor* sistem operasi dan menyulitkan manajemen berkas.

```
                    PERBANDINGAN KONSOLIDASI PARTISI
   ┌──────────────────────────────────────────────────────────────────┐
   │                                                                  │
   │  [TANPA KONSOLIDASI]                                             │
   │  Partisi 1 ──> part-00000.csv                                    │
   │  Partisi 2 ──> part-00001.csv ──> (200 File Pecahan - Lambat)    │
   │  Partisi N ──> part-00199.csv                                    │
   │                                                                  │
   │  [DENGAN COALESCE(1)]                                            │
   │  Partisi 1 ─┐                                                    │
   │  Partisi 2 ─┼──> Disatukan tanpa Full Shuffle ──> 1 File CSV     │
   │  Partisi N ─┘                                     (Cepat & Rapi) │
   │                                                                  │
   └──────────────────────────────────────────────────────────────────┘
```

### `coalesce(1)` vs `repartition(1)`
* **`repartition(1)`:** Memaksa terjadinya *Full Data Shuffle* (pertukaran seluruh data antar-node melalui jaringan) untuk membagi ulang partisi. Ini sangat boros waktu dan I/O jaringan.
* **`coalesce(1)` (Pilihan Terbaik):** Menyatukan (*merge*) partisi-partisi data yang ada secara langsung ke dalam 1 partisi tunggal **tanpa melakukan full shuffle**. Karena data yang diekspor adalah data hasil agregasi (ukurannya sudah menciut dari ratusan MB menjadi hanya beberapa KB/MB), `coalesce(1)` adalah operasi paling cepat, efisien, dan aman dari risiko *out-of-memory*.

---

## 2. Strategi Arsitektur: Mengapa Ekspor ke Local Filesystem?

Dalam arsitektur Big Data modern, terdapat pemisahan tegas antara:
1. **Cold Data Lake (HDFS):** Digunakan untuk menyimpan data mentah bervolume raksasa ($\approx 602\text{ MB}$ transaksi log) yang membutuhkan kapasitas besar dan replikasi blok terdistribusi.
2. **Analytical Serving Store (Local Filesystem):** Hasil olahan akhir yang sudah berukuran kompak ($\approx 5\text{ KB} - 1\text{ MB}$) disimpan di sistem berkas lokal mesin hosting (`file:///home/ubuntu/music_bigdata_project/output/`).

**Keuntungan Pendekatan Ini:**
* **Latensi Sub-Detik (*Sub-Second Query*):** Aplikasi Streamlit dapat membaca berkas hasil menggunakan pustaka `pandas.read_csv()` secara instan dalam hitungan milidetik.
* **Menghilangkan Ketergantungan Konektor Berat:** Aplikasi *dashboard* tidak perlu membuka koneksi jaringan JDBC/Thrift Server ke HDFS/Hive setiap kali pengguna menggeser *slider* atau memilih *filter*, menjaga performa aplikasi tetap responsif.

---

## 3. Anatomi Berkas Keluaran Apache Spark

Setelah skrip `processing_music.py` dijalankan pada Fase 3, folder `~/music_bigdata_project/output/` akan berisi 5 subdirektori analitik:

```text
~/music_bigdata_project/output/
├── top_artists/
│   ├── _SUCCESS                         <-- File penanda komputasi sukses (0 byte)
│   ├── .part-00000-...csv.crc           <-- File checksum integritas
│   └── part-00000-xxxx-xxxx.csv         <-- Berkas data CSV utama tunggal
├── top_tracks/
│   ├── _SUCCESS
│   └── part-00000-xxxx-xxxx.csv
├── genre_analytics/
│   ├── _SUCCESS
│   └── part-00000-xxxx-xxxx.csv
├── year_trends/
│   ├── _SUCCESS
│   └── part-00000-xxxx-xxxx.csv
└── audio_metrics/
    ├── _SUCCESS
    └── part-00000-xxxx-xxxx.csv
```

---

## 4. Struktur Skema 5 Berkas Data Hasil Agregasi

Pastikan skema data yang dihasilkan sesuai dengan variabel yang akan dipanggil oleh *dashboard* Streamlit pada Fase 5:

### 1. `top_artists` (Tabel Musisi Terpopuler)
* **Kolom:**
  * `artist` *(String)*: Nama musisi/grup musik.
  * `total_playcount` *(Long/Integer)*: Akumulasi jumlah total lagu musisi tersebut diputar oleh seluruh pengguna.
  * `avg_playcount_per_listen` *(Double)*: Rata-rata pemutaran per kejadian dengar.
  * `unique_tracks_count` *(Integer)*: Jumlah lagu unik milik musisi tersebut yang ada dalam sistem.

### 2. `top_tracks` (Tabel 100 Trek Lagu Terpopuler)
* **Kolom:**
  * `track_id` *(String)*: MSD Track ID.
  * `name` *(String)*: Judul lagu.
  * `artist` *(String)*: Musisi.
  * `genre` *(String)*: Kategori genre utama.
  * `year` *(Integer)*: Tahun rilis.
  * `spotify_preview_url` *(String)*: Tautan sampel audio 30 detik.
  * `spotify_id` *(String)*: Spotify ID lagu.
  * `danceability` *(Double)*: Skor kelayakan berdansa (0.0 - 1.0).
  * `total_plays` *(Long/Integer)*: Total frekuensi pemutaran lagu tersebut.
  * `unique_listeners` *(Integer)*: Total jumlah pendengar unik yang memutar lagu.

### 3. `genre_analytics` (Tabel Performa Genre)
* **Kolom:**
  * `genre` *(String)*: Nama genre musik (Rock, Pop, Jazz, dll.).
  * `total_genre_plays` *(Long/Integer)*: Total pemutaran untuk seluruh lagu dalam genre tersebut.
  * `avg_genre_danceability` *(Double)*: Rata-rata skor *danceability* genre tersebut.
  * `avg_duration_minutes` *(Double)*: Rata-rata panjang durasi lagu dalam satuan menit.
  * `total_artists` *(Integer)*: Jumlah musisi unik yang berkarya di genre terkait.

### 4. `year_trends` (Tabel Tren Lintas Dekade dan Tahun)
* **Kolom:**
  * `decade` *(Integer)*: Dekade rilis (1960, 1970, ..., 2010, 2020).
  * `year` *(Integer)*: Tahun rilis spesifik.
  * `yearly_playcount` *(Long/Integer)*: Total volume pemutaran lagu yang dirilis pada tahun tersebut.
  * `avg_danceability` *(Double)*: Rata-rata *danceability* lagu pada tahun tersebut.
  * `tracks_released` *(Integer)*: Jumlah katalog lagu yang dirilis pada tahun tersebut.

### 5. `audio_metrics` (Tabel Karakteristik Audio)
* **Kolom:**
  * `dance_category` *(String)*: Kategori kelayakan berdansa (*Low <0.4, Medium 0.4-0.7, High >=0.7*).
  * `category_playcount` *(Long/Integer)*: Total pemutaran pada kategori tersebut.
  * `total_stream_events` *(Long/Integer)*: Frekuensi transaksi streaming.
  * `avg_duration_min` *(Double)*: Rata-rata durasi lagu dalam kategori tersebut.

---

## 5. Skrip Otomasi Validasi dan Audit Data (`audit_output.py`)

Untuk mempermudah aplikasi Streamlit membaca file tanpa perlu pusing dengan nama partisi acak Spark (seperti `part-00000-xxxx.csv`), buatlah skrip utilitas Python yang:
1. Memverifikasi keberadaan file penanda `_SUCCESS`.
2. Menghitung jumlah baris data.
3. Menampilkan cuplikan ringkas ke terminal.

Jalankan perintah berikut di terminal Linux Anda:

```bash
cat << 'EOF' > ~/music_bigdata_project/scripts/audit_output.py
#!/usr/bin/env python3
# ==============================================================================
# Skrip Validasi & Audit Integritas Data Hasil Pemrosesan Spark
# ==============================================================================

import os
import glob
import pandas as pd

OUTPUT_DIR = os.path.expanduser("~/music_bigdata_project/output")

datasets = [
    "top_artists",
    "top_tracks",
    "genre_analytics",
    "year_trends",
    "audio_metrics"
]

print("=" * 75)
print("       AUDIT HASIL EKSPOR DATA AGREGASI SPARK (OUTPUT LAYER)")
print("=" * 75)

all_valid = True

for dataset_name in datasets:
    folder_path = os.path.join(OUTPUT_DIR, dataset_name)
    success_file = os.path.join(folder_path, "_SUCCESS")
    csv_pattern = os.path.join(folder_path, "part-*.csv")
    csv_files = glob.glob(csv_pattern)

    print(f"\n[*] Memeriksa Dataset: {dataset_name}")
    print(f"    - Lokasi Folder : {folder_path}")

    # 1. Cek keberadaan file _SUCCESS
    if os.path.exists(success_file):
        print("    - Status Sukses : [OK] File _SUCCESS ditemukan.")
    else:
        print("    - Status Sukses : [FAILED] File _SUCCESS TIDAK ditemukan!")
        all_valid = False

    # 2. Cek keberadaan file partisi CSV
    if csv_files:
        csv_file = csv_files[0]
        file_size_kb = round(os.path.getsize(csv_file) / 1024, 2)
        print(f"    - Berkas CSV    : {os.path.basename(csv_file)} ({file_size_kb} KB)")

        # 3. Baca dengan Pandas untuk memeriksa integritas baris
        try:
            df = pd.read_csv(csv_file)
            print(f"    - Dimensi Data  : {df.shape[0]} baris, {df.shape[1]} kolom")
            print(f"    - Kolom Terbaca : {list(df.columns)}")
            print("    - Pratinjau 2 Baris Pertama:")
            for idx, row in df.head(2).iterrows():
                print(f"      {dict(row)}")
        except Exception as e:
            print(f"    - [ERROR] Gagal membaca CSV: {e}")
            all_valid = False
    else:
        print("    - [FAILED] Tidak ditemukan berkas part-*.csv!")
        all_valid = False

print("\n" + "=" * 75)
if all_valid:
    print("[SUCCESS] SELURUH HASIL EKSPOR TERVERIFIKASI LENGKAP DAN VALID!")
    print("Data siap disambungkan ke Dashboard Streamlit pada Fase 5.")
else:
    print("[WARNING] Ditemukan kesalahan pada berkas ekspor. Silakan periksa kembali Fase 3.")
print("=" * 75 + "\n")
EOF
```

Jalankan skrip audit tersebut:

```bash
# Aktifkan virtual environment
cd ~/music_bigdata_project
source venv/bin/activate

# Eksekusi audit
python3 scripts/audit_output.py
```

### Expected Output di Terminal:
```text
===========================================================================
       AUDIT HASIL EKSPOR DATA AGREGASI SPARK (OUTPUT LAYER)
===========================================================================

[*] Memeriksa Dataset: top_artists
    - Lokasi Folder : /home/ubuntu/music_bigdata_project/output/top_artists
    - Status Sukses : [OK] File _SUCCESS ditemukan.
    - Berkas CSV    : part-00000-xxxx.csv (12.45 KB)
    - Dimensi Data  : 200 baris, 4 kolom
    - Kolom Terbaca : ['artist', 'total_playcount', 'avg_playcount_per_listen', 'unique_tracks_count']

[*] Memeriksa Dataset: top_tracks
    - Lokasi Folder : /home/ubuntu/music_bigdata_project/output/top_tracks
    - Status Sukses : [OK] File _SUCCESS ditemukan.
    - Berkas CSV    : part-00000-xxxx.csv (18.32 KB)
    - Dimensi Data  : 100 baris, 10 kolom

...

===========================================================================
[SUCCESS] SELURUH HASIL EKSPOR TERVERIFIKASI LENGKAP DAN VALID!
Data siap disambungkan ke Dashboard Streamlit pada Fase 5.
===========================================================================
```

---

## 6. Perintah Pemeriksaan Cepat via Bash Terminal

Jika Anda ingin memeriksa isi file secara langsung tanpa skrip Python, gunakan perintah Linux berikut:

```bash
# 1. Menampilkan 5 artis terpopuler dari file CSV hasil Spark
head -n 6 ~/music_bigdata_project/output/top_artists/part-*.csv | column -t -s,

# 2. Menampilkan 5 genre musik teratas
head -n 6 ~/music_bigdata_project/output/genre_analytics/part-*.csv | column -t -s,

# 3. Menampilkan total ukuran seluruh file output
du -sh ~/music_bigdata_project/output/*
```

---

## 7. Panduan *Troubleshooting* Masalah Umum Fase 4

### Masalah 1: `FileAlreadyExistsException` saat Spark Menyimpan File
* **Penyebab:** Folder output lokal sudah ada dari proses eksekusi sebelumnya, dan Spark menolak menimpanya jika tidak menggunakan mode penimpaan.
* **Solusi:** Pastikan di kode Spark Anda selalu menyertakan mode overwrite:
  ```python
  df.coalesce(1).write.mode("overwrite").option("header", "true").csv(...)
  ```

### Masalah 2: Nama File Partisi Acak Membingungkan Aplikasi Frontend
* **Penyebab:** Spark selalu menamai file output dengan format `part-00000-<uuid>-c000.csv`.
* **Solusi Standar Streamlit:** Di dalam skrip Streamlit, gunakan pustaka bawaan Python `glob` untuk membaca file CSV pertama di dalam folder target:
  ```python
  import glob
  import pandas as pd

  files = glob.glob("/home/ubuntu/music_bigdata_project/output/top_artists/*.csv")
  df_top_artists = pd.read_csv(files[0])
  ```
  *(Dengan metode `glob.glob()`, Anda tidak perlu mengganti nama file partisi secara manual!)*

---

## Ringkasan Perintah Cepat (*Cheat Sheet* Fase 4)
```bash
cd ~/music_bigdata_project
source venv/bin/activate
python3 scripts/audit_output.py
```
Langkah selanjutnya: Lanjutkan ke **`05_Fase5_Dashboard_Streamlit.md`** untuk membangun *dashboard* visual web interaktif!

# MATERI PRESENTASI: ARCHITECTURE & BIG DATA ANALYTICS
## Sistem Analisis Skala Besar Riwayat Pemutaran dan Karakteristik Musik (*Music Streaming & User Listening Behavior Analytics*)

> **Petunjuk Penggunaan:**  
> Berkas ini disusun khusus dalam bentuk poin-poin terstruktur (*bullet points*) yang ringkas, padat, dan profesional sehingga dapat **langsung disalin (*copy-paste*) ke dalam slide PowerPoint (PPT)**.

---

### SLIDE 1: JUDUL PRESENTASI
- **Judul:** Sistem Analisis Skala Besar Riwayat Pemutaran dan Karakteristik Musik
- **Sub-judul:** Perancangan Arsitektur Big Data 5-Layer Menggunakan Hadoop HDFS, Apache Spark, dan Streamlit
- **Studi Kasus:** Million Song Dataset + Spotify + Last.fm (9,71 Juta Log Pemutaran)
- **Mata Kuliah:** Teknologi Big Data
- **Kelompok:** `[Isi Nomor/Nama Kelompok]`
- **Anggota:**
  - `[Nama Anggota 1]` - `[NPM]`
  - `[Nama Anggota 2]` - `[NPM]`
  - `[Nama Anggota 3]` - `[NPM]`

---

### SLIDE 2: LATAR BELAKANG
- **Ledakan Data Industri Musik Digital:**
  - Platform streaming modern (Spotify, Apple Music) menghasilkan jutaan log interaksi pendengar (*listening scrobbles*) setiap hari.
- **Kebutuhan Penggabungan Data Kompleks:**
  - Data konsumsi tidak cukup hanya disimpan sebagai log mentah; perlu dihubungkan (*join*) dengan metadata katalog lagu, genre, dan fitur sinyal audio.
- **Tuntutan Pengambilan Keputusan Bisnis Cepat:**
  - Industri membutuhkan wawasan instan mengenai lagu yang sedang tren, segmentasi karakteristik lagu populer (*danceability*, durasi), dan loyalitas pendengar untuk strategi kurasi *playlist* serta promosi musisi.
- **Tantangan Komputasi Skala Besar:**
  - Membutuhkan sistem pemrosesan terdistribusi yang efisien untuk memproses jutaan rekaman tanpa menyebabkan hambatan memori atau *downtime*.

---

### SLIDE 3: OBJEKTIF CASE STUDY - RUMUSAN MASALAH
1. **Skalabilitas Operasi Join & Agregasi:**
   - Bagaimana memproses penggabungan (*join*) data riwayat dengar berukuran 9,71 juta baris dengan data katalog lagu secara cepat dan hemat sumber daya?
2. **Identifikasi Tren & Dominasi Musik:**
   - Siapa musisi dan lagu terpopuler, serta bagaimana distribusi konsumsi musik antar-genre dan lintas dekade (1950–2025)?
3. **Analisis Karakteristik Fitur Audio:**
   - Apakah lagu dengan tingkat kelayakan berdansa (*danceability*) tinggi memiliki frekuensi pemutaran yang lebih dominan dibanding lagu bertempo lambat?
4. **Penyajian Data Berlatensi Rendah (*Sub-Second Serving*):**
   - Bagaimana menyajikan hasil agregasi big data ke antarmuka dashboard eksekutif agar tetap interaktif tanpa harus menghitung ulang data mentah?

---

### SLIDE 4: OBJEKTIF CASE STUDY - TUJUAN PENELITIAN
1. **Merancang Arsitektur 5-Layer End-to-End:**
   - Membangun arsitektur Big Data terpadu mulai dari *Data Source*, *Storage*, *Processing*, *Serving*, hingga *Visualization*.
2. **Implementasi Optimasi Komputasi Terdistribusi:**
   - Menerapkan teknik *Broadcast Hash Join* dan *Feature Pruning* menggunakan **Apache Spark** untuk memangkas waktu pemrosesan log 9,71 juta baris hingga di bawah 65 detik.
3. **Mengekstraksi Wawasan Bisnis Deskriptif & Diagnostik:**
   - Menghasilkan ringkasan analitik musisi terpopuler, dinamika preferensi genre, tren rilis historis, dan korelasi *danceability*.
4. **Membangun Dashboard Interaktif & Audio Preview:**
   - Menyajikan dashboard web berbasis **Streamlit** dengan metrik KPI, filter multi-dimensi, dan widget pemutar cuplikan audio 30 detik Spotify.

---

### SLIDE 5: WHY BIG DATA?
- **Kegagalan RDBMS Konvensional pada Skala Ini:**
  - **Disk I/O Thrashing:** Eksekusi `JOIN` dan `GROUP BY` antara tabel transaksi 9,71 juta baris dengan tabel metadata pada RDBMS single-node (MySQL/PostgreSQL) melampaui kapasitas *buffer pool* RAM, memicu penulisan file sementara ke disk yang memperlambat kueri hingga puluhan menit/gagal.
  - **Skema Kaku (*Rigid Schema*):** Metadata musik mengandung atribut semi-terstruktur seperti daftar *tags* bebas Last.fm dan nilai anomali/kosong yang sulit diakomodasi skema ketat RDBMS.
- **Keunggulan Solusi Big Data (Hadoop & Spark):**
  - **Penyimpanan Terdistribusi (HDFS):** Data mentah dipartisi menjadi blok-blok 128 MB yang aman dan dapat dibaca paralel.
  - **Komputasi In-Memory (Apache Spark):** Pemrosesan berbasis DAG (Directed Acyclic Graph) meminimalkan I/O disk, berjalan 10–100x lebih cepat dibanding MapReduce klasik.
  - **Kemudahan Skalabilitas Horizontal (*Scale-Out*):** Arsitektur siap diskalakan ke multi-node klaster jika data meningkat 10x hingga 100x tanpa perlu merombak ulang basis kode.

---

### SLIDE 6: ANALISIS 3V (VOLUME, VELOCITY, VARIETY)
- **1. Volume (Ukuran Data Masif):**
  - **Data Transaksi (`User Listening History.csv`):** 9.711.301 baris (~602,52 MB).
  - **Data Metadata (`Music Info.csv`):** 50.683 baris (~14,99 MB, 10 atribut terpilih).
  - **Total Input Mentah:** 9.761.984 baris (~617,51 MB), setara 5 blok fisik HDFS (@ 128 MB/blok); mengembang menjadi 1,5–2 GB saat di-deserialisasi di RAM.
- **2. Velocity (Kecepatan Pemrosesan & Akses):**
  - **Pola Aliran:** *End-of-Day Batch Processing* (pemrosesan akumulasi harian).
  - **Kecepatan ETL & Agregasi:** Pemrosesan Spark tuntas dalam **40–65 detik** (*throughput* komputasi ~150.000 baris/detik).
  - **Kecepatan Penyajian (*Serving*):** Akses dashboard web berlatensi **< 1 detik** (*sub-second*) menggunakan teknik *caching in-memory*.
- **3. Variety (Keberagaman Format & Tipe Data):**
  - **Data Terstruktur:** ID relasional (`track_id`, `user_id`, `playcount`).
  - **Data Numerik Kontinu:** Indeks audio Spotify (`danceability` skala 0.0–1.0).
  - **Data Temporal & Diskrit:** Tahun rilis (`year`), durasi (`duration_ms`).
  - **Data Semi-Terstruktur / Teks Bebas:** Genre musik dan *tags* kata kunci Last.fm.
  - **Data Multimedia:** Tautan audio streaming MP3 30 detik (`spotify_preview_url`).

---

### SLIDE 7: TEKNOLOGI BIG DATA YANG DIGUNAKAN
- **Infrastruktur & OS:**
  - **Linux Ubuntu VM (Single-Node Klaster):** Lingkungan server terisolasi dengan 4 vCPU dan 8 GB RAM.
  - **OpenJDK 11:** Java Virtual Machine (JVM) pendukung runtime Hadoop dan Apache Spark.
- **Storage Layer:**
  - **Hadoop HDFS (Hadoop Distributed File System):** Media penyimpanan terdistribusi untuk menjamin redundansi dan *partitioned block access* data mentah.
- **Processing Layer:**
  - **Apache Spark (PySpark 3.5.0):** Mesin pemrosesan paralel *in-memory* dengan DAG engine untuk tahap pembersihan, transformasi, join, dan agregasi.
- **Serving Layer:**
  - **Local Analytical CSV Data Mart (via `coalesce(1)`):** Repositori data ringkas terstruktur yang siap dibaca instan tanpa membebani storage.
- **Visualization & Presentation Layer:**
  - **Streamlit (v1.30+):** Framework antarmuka web interaktif berbasis Python yang ringan dan cepat.
  - **Plotly Express:** Pustaka visualisasi grafik interaktif (Bar Chart, Pie Chart, Trend Area).
  - **HTML5 Audio Engine (`st.audio`):** Pemutar audio *native* untuk memainkan cuplikan lagu Spotify.

---

### SLIDE 8: ARSITEKTUR SISTEM (LAYERED ARCHITECTURE)
Arsitektur dirancang secara modular mengikuti pola **5-Layer Architecture** sesuai diagram alur sistem:

1. **Layer 1: Data Source & Ingestion (CSV)**
   - **Komponen:** Dua berkas sumber data mentah, yaitu `User Listening History.csv` (602,52 MB / 9,71M baris / 3 kolom) dan `Music Info.csv` (14,99 MB / 10 kolom terpilih).
   - **Peran:** Ingesti data dilakukan menggunakan **HDFS Command Line Client** (`hdfs dfs -put`) untuk mentransfer berkas dari local storage ke lingkungan klaster data lake secara andal.

2. **Layer 2: Distributed Storage Layer**
   - **Komponen:** **Hadoop Distributed File System (HDFS Data Lake Storage)**.
   - **Peran:** Menyimpan data mentah dalam blok-blok terdistribusi (128 MB per blok) dengan jaminan redundansi, replikasi data, dan kemampuan pembacaan paralel (*data locality*) untuk komputasi downstream.

3. **Layer 3: Processing Engine (Apache Spark / PySpark)**
   - **Komponen:** Mesin komputasi terdistribusi **PySpark** dengan alokasi memori in-memory (*4 GB Driver + 4 GB Executor*).
   - **Peran:** Menjalankan eksekusi transformasi dan analitik berat: inisialisasi PySpark Session, pembacaan paralel dengan seleksi kolom (*projection 10 & 3 kolom*), pembersihan data & *type casting*, penggabungan data via *Broadcast Join ON track_id*, hingga kalkulasi agregasi metrik musik (Artist, Genre, Year, Audio).

4. **Layer 4: Output Serving Storage**
   - **Komponen:** **Partition Coalescence (`coalesce(1)`)** & **Local Analytical Serving Store** (Direktori berkas CSV ringkas `output/`).
   - **Peran:** Menjembatani hasil komputasi berat Spark menuju layer penyaji dengan merampingkan partisi data menjadi berkas CSV tunggal per metrik, membebaskan dashboard dari beban komputasi langsung.

5. **Layer 5: Interactive Visualization**
   - **Komponen:** **Streamlit Web App (`dashboard_music.py`)** & **Web Dashboard UI**.
   - **Peran:** Menyediakan antarmuka visual interaktif berbasis web (port 8501) yang menampilkan 4 Kartu KPI Utama, papan peringkat musisi/lagu (*Leaderboards*), grafik distribusi Plotly, dan pemutar audio interaktif (*Spotify 30-Sec Audio Player*).

---

### SLIDE 9: ALUR KERJA SISTEM (END-TO-END WORKFLOW)

Alur kerja sistem mengintegrasikan aliran data dari hulu ke hilir secara otomatis, terstruktur, dan teroptimasi melalui 5 tahapan utama berikut:

#### 1. Tahap Data Source & Ingestion (Local File ke HDFS)
Pada tahap awal, berkas log transaksi berskala besar (`User Listening History.csv` berukuran 602,52 MB) dan berkas katalog metadata (`Music Info.csv` berukuran 14,99 MB) disiapkan di staging direktori lokal. Melalui utilitas HDFS Command Line Client, data di-ingest secara batch ke jalur penyimpanan terdistribusi klaster HDFS.
- **Operasi Teknis:** Perintah `hdfs dfs -put *.csv /user/bigdata/music_project/raw/` mentransfer berkas mentah.
- **Tujuan:** Memindahkan data dari penyimpanan file sistem konvensional ke arsitektur penyimpanan terdistribusi agar siap diproses secara paralel oleh worker node.

#### 2. Tahap Distributed Storage di HDFS Data Lake
Setelah proses ingesti selesai, HDFS NameNode mengelola alokasi blok fisik dan DataNode menyimpan potongan data secara terdistribusi. Dataset riwayat dengar 602 MB dipecah menjadi 5 blok fisik independen (@ 128 MB per blok), sedangkan berkas metadata 15 MB disimpan dalam 1 blok tunggal.
- **Karakteristik Penyimpanan:** Replikasi blok otomatis, ketahanan terhadap kegagalan perangkat keras (*fault tolerance*), dan dukungan partisi fisik.
- **Tujuan:** Membuka akses pembacaan terbagi (*splitable reads*) sehingga executor Spark dapat membaca data secara bersamaan tanpa menimbulkan disk contention.

#### 3. Tahap Pemrosesan Terdistribusi (Apache Spark / PySpark Engine)
Tahap ini merupakan inti komputasi analitik, di mana PySpark Session membaca data mentah dari HDFS secara in-memory dan menjalankan serangkaian pipeline transformasi:
- **Parallel Read & Column Projection:** Spark memangkas kolom metadata yang tidak relevan (*feature pruning* dari 22+ kolom menjadi 10 kolom terpilih) dan hanya membaca 3 kolom transaksi (`track_id`, `user_id`, `playcount`), mereduksi konsumsi memori kerja hingga >60%.
- **Data Cleansing & Type Casting:** Memfilter data transaksi anomali (`playcount <= 0` dan `track_id null`), membatasi rentang rilis musik valid (1950–2025), mengonversi tipe data numerik (`IntegerType`, `DoubleType`), serta menetapkan nilai *fallback* pada metadata yang kosong (`"Unknown Artist"`, `"Unclassified"`).
- **Broadcast Hash Join:** Menggabungkan tabel fakta transaksi (9,71 juta baris) dengan tabel dimensi metadata (50,6 ribu baris) berbasis kunci `track_id`. Karena tabel metadata berukuran kecil (~15 MB, di bawah batas ambang 50 MB), Spark menyalin metadata ke memori setiap worker node (*broadcast variable*), menghindari proses *network shuffling* masif dan memangkas waktu join hingga hitungan detik.
- **Multi-Metric Aggregations:** Menghitung 5 ringkasan metrik analitik secara paralel: top artis (P1), top 100 lagu (P2), analitik genre (P3), tren dekade rilis (P4), dan segmentasi tingkat kelayakan berdansa (*danceability*) (P5).

#### 4. Tahap Konsolidasi Partisi & Output Serving Storage
Data hasil agregasi yang sebelumnya tersebar di berbagai partisi memori executor kemudian dikonsolidasikan untuk disiapkan ke layer serving.
- **Partition Coalescence:** Menerapkan fungsi `.coalesce(1)` untuk menyatukan fragmen-fragmen hasil perhitungan menjadi satu berkas CSV tunggal per tabel analitik tanpa memicu *full shuffle*.
- **Penyimpanan Serving Data Mart:** Mengekspor 5 tabel ringkas ke direktori `output/` (`top_artists`, `top_tracks`, `genre_analytics`, `year_trends`, `audio_metrics`) lengkap dengan berkas penanda integritas `_SUCCESS`.
- **Tujuan:** Memisahkan beban analitik berat di Spark dari akses pengguna, menghasilkan dataset siap saji berukuran sangat kecil (beberapa KB) yang dapat dibaca instan.

#### 5. Tahap Visualisasi Interaktif & Audio Streaming (Streamlit)
Aplikasi antarmuka web Streamlit (`dashboard_music.py`) bertindak sebagai visualizer eksekutif yang membaca data dari serving layer:
- **In-Memory Caching (`@st.cache_data`):** Data mart CSV dimuat ke memori browser/web server hanya sekali saat inisialisasi, menjamin waktu respons pergantian filter di bawah 1 detik (*sub-second latency*).
- **Interaktivitas UI:** Menyajikan 4 Kartu KPI utama, grafik Plotly yang reaktif terhadap perubahan slider tahun rilis, multiselect genre, dan filter *danceability*.
- **Audio Playback Engine:** Komponen HTML5 `st.audio` mengalirkan cuplikan audio MP3 30 detik secara langsung dari CDN Spotify berdasarkan pilihan lagu pada dropdown pengguna, memberikan validasi audio nyata terhadap hasil analisis data.

---

### SLIDE 10: IMPLEMENTASI SISTEM (SLIDE TANGKAPAN LAYAR / SCREENSHOT)
> *Halaman ini disiapkan sebagai tempat meletakkan tangkapan layar (screenshot) bukti eksekusi implementasi sistem.*

- **Screenshot 1: Eksekusi Pipeline PySpark di Terminal Linux**
  - *Panduan Tangkapan Layar:* Masukkan tangkapan layar terminal saat menjalankan `python3 processing_music.py` yang memperlihatkan log proses 1/5 s.d. 5/5 dan tulisan `Eksekusi Pipeline ETL Selesai dalam XX.XX detik!`.
- **Screenshot 2: Validasi Audit Integritas Output (`audit_output.py`)**
  - *Panduan Tangkapan Layar:* Masukkan tangkapan layar output `python3 audit_output.py` dengan status kelima tabel bertanda `[OK]` dan `_SUCCESS Valid`.
- **Screenshot 3: Dashboard Eksekutif - Overview & Top Tracks (Tab 1)**
  - *Panduan Tangkapan Layar:* Masukkan tangkapan layar dashboard Streamlit bagian atas yang menampilkan 4 Kartu KPI dan grafik horizontal Bar Chart musisi/lagu teratas.
- **Screenshot 4: Widget Cuplikan Audio Interaktif (Spotify Audio Player)**
  - *Panduan Tangkapan Layar:* Masukkan tangkapan layar dropdown pemilihan lagu dan pemutar audio HTML5 yang sedang aktif memutar lagu di Tab 1.
- **Screenshot 5: Analisis Genre & Tren Lintas Dekade (Tab 2 & Tab 3)**
  - *Panduan Tangkapan Layar:* Masukkan tangkapan layar Pie Chart persebaran genre musik dan Area Chart evolusi tren pemutaran serta *danceability* dari tahun 1950 hingga 2025.
- **Screenshot 6: Interaktivitas Filter Sidebar**
  - *Panduan Tangkapan Layar:* Masukkan tangkapan layar saat slider rentang tahun atau filter genre diubah di panel kiri dan grafik otomatis ter-update secara instan.

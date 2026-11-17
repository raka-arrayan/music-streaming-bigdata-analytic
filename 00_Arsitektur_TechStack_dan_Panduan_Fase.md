# SISTEM ARSITEKTUR, TECH STACK, DAN PANDUAN IMPLEMENTASI PER FASE
## Proyek Akhir Teknologi Big Data: Analisis Skala Besar Riwayat Pemutaran Musik Berbasis Apache Hadoop dan Apache Spark

---

### Informasi Umum Dokumen
* **Topik Proyek:** *Music Streaming & User Listening Behavior Analytics*
* **Dataset:** Million Song Dataset + Spotify + Last.fm ($\approx 9{,}71$ Juta Baris Log Pemutaran + $50.683$ Metadata Trek Lagu)
* **Tujuan Dokumen:** Dokumen ini berfungsi sebagai **Peta Jalan Induk (*Master Blueprint*)** yang merinci seluruh teknologi (*Tech Stack*), arsitektur aliran data hulu ke hilir (*End-to-End Solution Architecture*), serta bedah filosofi, tujuan, langkah teknis, dan hasil konkret dari setiap fase implementasi (Fase 1 hingga Fase 6).

---

## I. Tech Stack (Teknologi yang Digunakan & Fungsinya)

Pemilihan teknologi dalam proyek ini mengadopsi standar industri rekayasa Big Data (*modern data engineering stack*). Setiap komponen dipilih berdasarkan peran fungsional dan kapabilitasnya dalam menangani data bervolume masif:

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                           MATRIX TEKNOLOGI PROYEK                               │
├─────────────────────┬──────────────────────────┬────────────────────────────────┤
│ Komponen Lapisan    │ Perangkat Lunak / Tools  │ Peran Fungsional Utama         │
├─────────────────────┼──────────────────────────┼────────────────────────────────┤
│ Distributed Storage │ Apache Hadoop HDFS       │ Data Lake Terdistribusi        │
│ Cluster Resource    │ Apache Hadoop YARN       │ Manajemen Resource & Antrean   │
│ Processing Engine   │ Apache Spark / PySpark   │ Distributed In-Memory Engine   │
│ Runtime Language    │ Python 3 (Virtualenv)    │ Bahasa Skrip & Driver Logika   │
│ Serving Data Store  │ Local OS Filesystem      │ Penyimpanan Analitik Hasil     │
│ Intermediate Format │ CSV Terkonsolidasi       │ Kontrak Data Antar-Lapisan     │
│ Serving & Web App   │ Streamlit Framework      │ Antarmuka Dashboard Interaktif │
│ Visual Analytics    │ Plotly Express & Altair  │ Visualisasi Grafik Reaktif     │
│ Audio Streaming     │ Spotify Web API URL      │ Pemutar Cuplikan Musik 30 Detik│
│ Host Environment    │ Ubuntu Linux (Single-VM) │ Lingkungan Sistem Operasi POSIX│
└─────────────────────┴──────────────────────────┴────────────────────────────────┘
```

### 1. Apache Hadoop HDFS (*Hadoop Distributed File System*)
* **Fungsi:** Bertindak sebagai *Data Lake* terdistribusi yang menyimpan data mentah berukuran besar (`User Listening History.csv` $\approx 602{,}52\text{ MB}$ dan `Music Info.csv` $\approx 14{,}99\text{ MB}$).
* **Kelebihan & Alasan Penggunaan:**
  * **Data Block Partitioning:** Memecah berkas data transaksi raksasa menjadi blok-blok berukuran 128 MB, memungkinkan pemrosesan dibaca secara simultan (*parallel streaming reads*) oleh banyak *worker cores*.
  * **High-Throughput Streaming Access:** Dirancang khusus untuk pola komputasi *Write-Once, Read-Many-Times* yang menjadi karakteristik beban kerja analitik (*batch analytical workloads*).
  * **Fault-Tolerance:** Menjaga integritas data mentah melalui pencatatan metadata NameNode dan *checksum* blok secara otomatis.

### 2. Apache Hadoop YARN (*Yet Another Resource Negotiator*)
* **Fungsi:** Mengelola alokasi sumber daya komputasi (*CPU vCores* dan memori RAM klaster) serta mengatur penjadwalan eksekusi tugas (*job scheduling*) di tingkat klaster.
* **Kelebihan & Alasan Penggunaan:** Memisahkan peran manajemen penyimpanan (HDFS) dengan manajemen komputasi (YARN), sehingga alokasi memori untuk eksekutor Spark dapat dikontrol secara dinamis.

### 3. Apache Spark & PySpark (*Unified Distributed Analytics Engine*)
* **Fungsi:** Mesin pemrosesan komputasi utama yang bertanggung jawab atas proses ekstraksi, transformasi (*filtering, projection, type casting*), operasi penggabungan (*Broadcast Hash Join*), serta agregasi multi-dimensi pada $\approx 9{,}71$ juta rekaman data.
* **Kelebihan & Alasan Penggunaan:**
  * **In-Memory Computing via DAG (Directed Acyclic Graph):** Melakukan seluruh rantai transformasi langsung di memori RAM tanpa menulis data perantara ke piringan disk, menghasilkan kecepatan $10\text{--}100\times$ lebih tinggi dibanding MapReduce tradisional.
  * **Catalyst Optimizer & Tungsten Engine:** Mengoptimalkan rencana eksekusi (*physical execution plan*) secara otomatis, termasuk pemilihan algoritma *join* teroptimasi (*Broadcast Hash Join* alih-alih *Sort-Merge Join*).
  * **PySpark DataFrame API:** Menyediakan abstraksi data tabular terdistribusi yang ekspresif, intuitif, dan terintegrasi mulus dengan ekosistem data Python.

### 4. Python 3 & Virtual Environment (`venv`)
* **Fungsi:** Menyediakan lingkungan eksekusi bahasa pemrograman terisolasi untuk menulis skrip *data pipeline* Spark dan aplikasi antarmuka Streamlit.
* **Kelebihan & Alasan Penggunaan:** Menghindari konflik versi dependensi pustaka (*dependency mismatch*) dengan pustaka sistem operasi Linux bawaan, serta menjamin portabilitas kode program (*reproducible environment*).

### 5. Streamlit Framework
* **Fungsi:** Antarmuka web pengguna (*frontend*) yang menyajikan wawasan analitik hasil komputasi Spark ke dalam bentuk *dashboard* visual interaktif.
* **Kelebihan & Alasan Penggunaan:**
  * Mampu mengubah skrip data Python menjadi aplikasi web *full-stack* berbasis komponen reaktif secara cepat tanpa memerlukan kode HTML/CSS/JavaScript manual.
  * Memiliki fitur *caching* bawaan (`@st.cache_data`) yang membuat waktu render *dashboard* menjadi sub-detik (*sub-second latency*).
  * Mendukung pemutar audio HTML5 bawaan (`st.audio`) yang memungkinkan integrasi langsung sampel audio Spotify 30 detik.

### 6. Plotly Express & Visualisasi Interaktif
* **Fungsi:** Menghasilkan grafik batang, diagram donat (*pie*), diagram sebaran (*scatter*), dan diagram area interaktif.
* **Kelebihan & Alasan Penggunaan:** Grafik bersifat reaktif, mendukung fitur *zoom*, *hover tooltips*, serta penyaringan visual dinamis saat pengguna mengeksplorasi data musik.

### 7. Ubuntu Linux Virtual Machine (Environment Single-Node)
* **Fungsi:** Sistem operasi dasar yang menjalankan seluruh *daemons* Hadoop, eksekutor Spark, dan server Streamlit.
* **Kelebihan & Alasan Penggunaan:** Merupakan lingkungan standar industri untuk ekosistem *open-source Big Data*, memberikan manajemen memori POSIX dan soket jaringan yang stabil.

---

## II. Arsitektur Keseluruhan Sistem (*End-to-End Solution Architecture*)

Sistem dirancang menggunakan arsitektur berlapis (*Layered Architecture*) yang membagi siklus hidup data menjadi 5 lapisan fungsional modular:

```mermaid
flowchart TD
    subgraph L1["1. DATA SOURCE LAYER (SUMBER MENTAH)"]
        DS1["Music Info.csv<br/>(~14.99 MB / 50.683 Lagu)"]
        DS2["User Listening History.csv<br/>(~602.52 MB / 9.711.301 Baris)"]
    end

    subgraph L2["2. INGESTION & STORAGE LAYER (DATA LAKE)"]
        ING["HDFS Command Line Ingestion<br/>(hdfs dfs -put)"]
        HDFS[("Hadoop Distributed File System<br/>(HDFS Data Lake - 128 MB Block Size)")]
        DS1 --> ING
        DS2 --> ING
        ING --> HDFS
    end

    subgraph L3["3. PROCESSING LAYER (APACHE SPARK / PYSPARK)"]
        READ["Parallel Block Reader & Schema Enforcement"]
        PRUNE["Feature Pruning:<br/>• Music Info: 10 Kolom Kunci<br/>• History: 3 Kolom Kunci"]
        CLEAN["Data Cleansing & Type Casting:<br/>(year, duration_ms, danceability, playcount)"]
        JOIN["Optimized Broadcast Hash Join<br/>(ON track_id)"]
        AGG["Multi-Metric Parallel Aggregations:<br/>1. Top Artists | 2. Top Tracks | 3. Genre Analytics<br/>4. Year Trends | 5. Audio Danceability"]
        
        HDFS --> READ --> PRUNE --> CLEAN --> JOIN --> AGG
    end

    subgraph L4["4. OUTPUT STORAGE LAYER (SERVING STORE)"]
        COAL["DataFrame.coalesce(1)<br/>Merge Partisi Tanpa Full Shuffle"]
        STORE[("Local Analytical CSV Store<br/>(Direktori Output Analitik Ringkas)")]
        AGG --> COAL --> STORE
    end

    subgraph L5["5. SERVING & VISUALIZATION LAYER (STREAMLIT)"]
        CACHE["Streamlit Caching Engine (@st.cache_data)"]
        UI["Interactive Web Dashboard:<br/>• KPI Cards (9.71 Juta Transaksi)<br/>• Spotify Audio Preview Player (30s)<br/>• Dynamic Filters (Genre, Year Slider, Danceability)"]
        STORE --> CACHE --> UI
    end

    style HDFS fill:#ff9900,stroke:#333,stroke-width:2px,color:#000
    style JOIN fill:#e25a19,stroke:#333,stroke-width:2px,color:#fff
    style AGG fill:#e25a19,stroke:#333,stroke-width:2px,color:#fff
    style STORE fill:#2980b9,stroke:#333,stroke-width:2px,color:#fff
    style UI fill:#2ecc71,stroke:#333,stroke-width:2px,color:#fff
```

### Rincian Aliran Data dari Hulu ke Hilir:
1. **Dari Hulu (*Data Source* ke HDFS):** File mentah CSV diunduh lalu diunggah ke HDFS. Sistem HDFS memecah file $\approx 602{,}52\text{ MB}$ menjadi 5 blok fisik berukuran 128 MB. Ini menjamin data siap dibaca oleh banyak *thread* secara bersamaan.
2. **Dari Storage ke Engine (*HDFS* ke Spark):** PySpark membaca blok-blok data dari HDFS secara terdistribusi. Spark menerapkan teknik **Projection Pushdown** dengan hanya membaca 10 kolom pada `Music Info` dan 3 kolom pada `User Listening History`, menghemat penggunaan RAM hingga $>50\%$.
3. **Komputasi Inti (*In-Memory Broadcast Hash Join*):** Karena ukuran metadata lagu ringkas ($\approx 15\text{ MB}$), Spark menyebarkan (*broadcast*) tabel ini ke seluruh *core worker*. Penggabungan 9,71 juta data log riwayat pemutaran dilakukan secara lokal di RAM masing-masing *worker* tanpa terjadi *network shuffle*.
4. **Dari Engine ke Serving (*Spark* ke Output Lokal):** Data hasil agregasi disatukan menggunakan operasi `coalesce(1)` menjadi satu berkas CSV per metrik pada direktori analitik lokal.
5. **Ke Hilir (*Output* ke Pengguna Visual):** Dashboard Streamlit memuat file CSV hasil olahan ke dalam memori peramban dengan latensi sub-detik, menampilkan metrik makro, grafik interaktif, dan pemutar musik Spotify.

---

## III. Penjelasan Rinci Per Fase: Tujuan, Langkah, dan Hasil

Seluruh implementasi proyek diorganisasikan ke dalam **6 modul panduan praktis (*runbooks*)**. Setiap fase memiliki batasan tugas yang jelas dan menghasilkan *deliverables* konkret:

---

### FASE 1: Persiapan Environment & Ingesti Data ke Hadoop HDFS
*(Rujukan Modul: `01_Fase1_Persiapan_Environment_HDFS.md`)*

* **Tujuan:**
  Mempersiapkan infrastruktur penyimpanan terdistribusi Hadoop HDFS sebagai *Data Lake* utama, mengunduh dataset sumber dari Kaggle ke sistem lokal, serta melakukan ingesti data mentah berskala besar ($\approx 617{,}51\text{ MB}$) ke dalam HDFS agar siap diakses secara paralel oleh mesin pemroses.
* **Langkah:**
  1. Mengunduh dataset dari Kaggle menggunakan salah satu dari dua metode: via browser langsung atau menggunakan Kaggle API otomatis di terminal Ubuntu.
  2. Memeriksa dan memastikan variabel lingkungan sistem (`JAVA_HOME`, `HADOOP_HOME`, `PATH`) telah dikonfigurasi dengan benar.
  3. Menginisialisasi metadata NameNode melalui perintah format NameNode (khusus klaster baru).
  4. Menjalankan daemon HDFS dan YARN (`start-dfs.sh` dan `start-yarn.sh`).
  5. Memverifikasi status aktif daemon JVM menggunakan perintah `jps`.
  6. Membuat struktur direktori proyek di HDFS untuk menampung data mentah.
  7. Mengunggah berkas `User Listening History.csv` dan `Music Info.csv` ke direktori HDFS menggunakan perintah `hdfs dfs -put`.
  8. Memvalidasi integritas data yang terunggah melalui antarmuka HDFS Web UI dan pengecekan baris awal data.
* **Hasil:**
  * Dataset mentah berhasil diunduh dan tersimpan utuh di lingkungan lokal.
  * Layanan NameNode, DataNode, SecondaryNameNode, ResourceManager, dan NodeManager aktif berjalan di memori klaster.
  * Berkas `User Listening History.csv` ($\approx 602{,}52\text{ MB}$) dan `Music Info.csv` ($\approx 14{,}99\text{ MB}$) telah terdistribusi ke dalam blok-blok 128 MB di HDFS.
  * Data mentah siap dibaca secara terdistribusi oleh Spark. *(Pada fase ini belum dilakukan operasi join maupun agregasi data).*

---

### FASE 2: Setup Lingkungan Kerja Proyek, Virtual Environment, & Dependensi
*(Rujukan Modul: `02_Fase2_Setup_Project_dan_Dependencies.md`)*

* **Tujuan:**
  Membangun lingkungan pengembangan perangkat lunak yang terisolasi, bersih, dan terstandarisasi untuk eksekusi Apache Spark dan Streamlit, serta memastikan seluruh pustaka dependensi terpasang tanpa menimbulkan konflik dengan pustaka sistem operasi Linux.
* **Langkah:**
  1. Membuat struktur folder kerja modular di direktori lokal untuk menampung skrip pemrosesan, aplikasi antarmuka, dan direktori output hasil analisis.
  2. Membuat lingkungan virtual Python terisolasi (*Python Virtual Environment*).
  3. Menyusun berkas spesifikasi dependensi `requirements.txt` yang memuat pustaka utama: `pyspark==3.5.0`, `pandas`, `streamlit`, `plotly`, `matplotlib`, dan `seaborn`.
  4. Menginstal seluruh paket dependensi ke dalam lingkungan virtual menggunakan `pip`.
  5. Membuat dan menjalankan skrip pengujian koneksi PySpark untuk memvalidasi inisialisasi lokal SparkContext dan komunikasi terhadap Java Virtual Machine (JVM).
* **Hasil:**
  * Struktur direktori proyek lokal terbentuk rapi dan terstandardisasi.
  * Lingkungan Python terisolasi aktif dengan seluruh dependensi Big Data terinstal secara valid.
  * Uji koneksi SparkSession berhasil membuktikan bahwa PySpark dapat mengeksekusi komputasi data terdistribusi di atas JVM.

---

### FASE 3: Pipeline ETL, Broadcast Join, & Analisis Metrik dengan PySpark
*(Rujukan Modul: `03_Fase3_ETL_dan_Processing_PySpark.md`)*

* **Tujuan:**
  Mengeksekusi inti komputasi analitik Big Data (*Core Processing Engine*). Bertujuan membaca data dari HDFS, mereduksi kolom yang tidak diperlukan, membersihkan nilai anomali/null, menggabungkan data transaksi 9,71 juta baris dengan pustaka metadata lagu secara optimal (*Broadcast Hash Join*), serta mengomputasi 5 kelompok metrik analitik bisnis musik.
* **Langkah:**
  1. Menginisialisasi `SparkSession` dengan alokasi memori teroptimasi (RAM 4GB dan 200 partisi shuffle).
  2. Membaca dataset riwayat pemutaran dan metadata musik dari HDFS secara paralel.
  3. Menerapkan **Feature Pruning**: memfilter secara ketat hanya **10 kolom terpilih pada `Music Info.csv`** (`track_id`, `name`, `artist`, `spotify_preview_url`, `spotify_id`, `tags`, `genre`, `year`, `duration_ms`, `danceability`) dan **3 kolom pada `User Listening History.csv`** (`track_id`, `user_id`, `playcount`).
  4. Membersihkan data dari nilai null pada kunci relasi serta mengonversi tipe data numerik (*year*, *duration_ms*, *danceability*, *playcount*).
  5. Menjalankan operasi **Broadcast Hash Join** pada kunci `track_id` dengan menyebarkan tabel metadata ke seluruh memori *worker nodes*.
  6. Mengomputasi 5 analisis statistik makro secara paralel:
     * *Metrik 1:* Top Musisi Berdasarkan Akumulasi Pemutaran.
     * *Metrik 2:* Top 100 Trek Lagu Terpopuler dengan URL Sampel Audio Spotify.
     * *Metrik 3:* Analisis Pangsa Pemutaran dan Rata-rata Durasi per Genre.
     * *Metrik 4:* Tren Temporal Konsumsi Musik Berdasarkan Dekade dan Tahun Rilis.
     * *Metrik 5:* Segmentasi Preferensi Lagu Berdasarkan Skor *Danceability*.
* **Hasil:**
  * **Operasi JOIN Masif Berhasil Dilakukan:** Seluruh $\approx 9{,}71$ juta transaksi log riwayat pemutaran berhasil digabungkan dengan 50 ribu data katalog musik di memori RAM Spark tanpa hambatan *network shuffle*.
  * Lima kelompok DataFrame hasil agregasi metrik analitik musik berhasil dihitung secara akurat dalam waktu sekitar 40–65 detik.
  * Data analitik berada di memori klaster Spark dalam kondisi teragregasi dan siap diekspor ke tahap penyimpanan penyaji.

---

### FASE 4: Ekspor Data, Operasi Coalesce, & Manajemen Output Storage
*(Rujukan Modul: `04_Fase4_Ekspor_Output_Coalesce.md`)*

* **Tujuan:**
  Menjembatani sistem pemrosesan klaster terdistribusi dengan lapisan penyaji (*Serving Layer*), menyatukan pecahan partisi data memori Spark menjadi satu berkas fisik CSV tunggal per metrik, serta memvalidasi kelengkapan data hasil ekspor sebelum dikonsumsi oleh aplikasi antarmuka.
* **Langkah:**
  1. Menerapkan operasi **`coalesce(1)`** pada masing-masing DataFrame hasil agregasi untuk menggabungkan partisi terdistribusi tanpa melakukan *full network shuffle*.
  2. Mengekspor hasil agregasi dari memori Spark ke direktori analitik lokal dalam format CSV terstandarisasi dengan menyertakan *header*.
  3. Menjalankan skrip validasi otomatis `audit_output.py` untuk memverifikasi keberadaan file penanda `_SUCCESS` dan menguji keterbacaan data menggunakan Pandas.
  4. Memeriksa integritas jumlah baris dan kolom dari berkas CSV yang dihasilkan.
* **Hasil:**
  * Terbentuknya **5 berkas CSV tunggal hasil agregasi akhir** yang tersimpan di direktori analitik lokal:
    * `top_artists`: Tabel musisi terpopuler.
    * `top_tracks`: Tabel 100 lagu teratas lengkap dengan cuplikan URL audio.
    * `genre_analytics`: Ringkasan performa dan rata-rata durasi genre.
    * `year_trends`: Rekapitulasi tren dekade dan tahun rilis lagu.
    * `audio_metrics`: Segmentasi tingkat kelayakan berdansa (*danceability*).
  * Seluruh berkas berukuran sangat kompak ($\approx 5\text{ KB} - 1\text{ MB}$), berintegritas tinggi, dan **100% siap dikonsumsi secara instan oleh aplikasi visualisasi Streamlit**.

---

### FASE 5: Pembangunan Dashboard Visualisasi Interaktif Streamlit
*(Rujukan Modul: `05_Fase5_Dashboard_Streamlit.md`)*

* **Tujuan:**
  Mentransformasi berkas CSV hasil pemrosesan Big Data menjadi wawasan visual yang interaktif, modern, dan informatif melalui aplikasi web berbasis Streamlit untuk kebutuhan eksplorasi pengguna bisnis dan evaluasi akademis.
* **Langkah:**
  1. Membangun skrip aplikasi web `dashboard_music.py`.
  2. Mengimplementasikan fungsi pemuatan data dengan mekanisme *caching* (`@st.cache_data`) agar waktu muat visualisasi berlatensi sub-detik.
  3. Menggunakan modul pencari pola berkas untuk membaca berkas partisi CSV hasil `coalesce(1)` secara otomatis.
  4. Merancang komponen kartu ringkasan eksekutif (*KPI Cards*) untuk menampilkan total 9,71 juta transaksi, akumulasi *playcount* global, total musisi, dan genre terpopuler.
  5. Membangun antarmuka tabulasi yang terdiri dari:
     * *Tab 1:* Grafik musisi terpopuler, tabel lagu, dan **Widget Pemutar Audio Spotify 30 Detik**.
     * *Tab 2:* Donut chart pangsa genre dan diagram batang rata-rata durasi lagu.
     * *Tab 3:* Area chart tren musik berdasarkan era/tahun rilis lagu.
     * *Tab 4:* Visualisasi segmentasi karakteristik audio *danceability*.
  6. Menyediakan kontrol filter interaktif di bilah samping (*sidebar*): pilihan genre, slider rentang tahun rilis, dan slider ambang batas *danceability*.
  7. Menjalankan server aplikasi web Streamlit pada port lokal.
* **Hasil:**
  * Aplikasi web *dashboard* analitik aktif berjalan di peramban pengguna.
  * Pengguna dapat berinteraksi secara reaktif: memfilter visualisasi, menggeser rentang tahun rilis, melihat peringkat musisi, serta memutar langsung sampel lagu 30 detik dari Spotify.
  * Seluruh hasil olahan Big Data tersaji dalam bentuk wawasan bisnis visual yang siap dipresentasikan.

---

### FASE 6: Eksekusi End-to-End, Benchmarking Performa, & Panduan Demo
*(Rujukan Modul: `06_Fase6_Eksekusi_Benchmark_Demo.md`)*

* **Tujuan:**
  Mengintegrasikan seluruh subsistem dari hulu ke hilir ke dalam satu kesatuan orkestrasi otomatis, mengukur metrik efisiensi komputasi Spark secara kuantitatif (*benchmarking*), memantau kesehatan klaster melalui multi-web UI, serta memastikan kesiapan penuh saat demonstrasi tugas akhir.
* **Langkah:**
  1. Membangun dan menguji skrip orkestrasi master satu-klik `run_all.sh` yang menjalankan pengecekan HDFS, eksekusi `spark-submit`, audit berkas, hingga peluncuran Streamlit secara sekuensial.
  2. Melakukan pencatatan metrik performa komputasi: total durasi eksekusi, penggunaan memori RAM, dan *throughput* baris per detik.
  3. Melakukan audit komparasi performa antara Apache Spark dan basis data relasional konvensional.
  4. Memverifikasi seluruh antarmuka web monitoring klaster: HDFS UI (port 9870), YARN UI (port 8088), Spark Application UI (port 4040), dan Streamlit Dashboard (port 8501).
  5. Menyiapkan skenario demonstrasi langsung (*live demo walkthrough*) dan merumuskan jawaban ilmiah atas pertanyaan umum dosen penguji.
* **Hasil:**
  * Sistem Big Data terintegrasi penuh dan dapat dijalankan secara otomatis hanya dengan satu perintah terminal (`./run_all.sh`).
  * Bukti empiris kuantitatif diperoleh: sistem terbukti mampu memproses $\approx 9{,}71$ juta baris data transaksi hanya dalam waktu $\approx 40\text{--}65$ detik (*throughput* $\approx 150.000$ baris/detik).
  * Seluruh visualisasi monitoring klaster dan *dashboard* analitik terbukti berjalan mulus tanpa *error* fatal, menjamin perolehan nilai maksimal pada rubrik penilaian tugas akhir.

---

## Ringkasan Indeks Berkas Proyek

| Kode Berkas | Nama File Markdown | Peran & Isi Utama |
| :---: | :--- | :--- |
| **INDEX** | 📄 `00_Arsitektur_TechStack_dan_Panduan_Fase.md` | **Peta Jalan Induk, Tech Stack, & Bedah Tujuan/Langkah/Hasil 6 Fase** |
| **MASTER** | 📘 `Proposal_dan_Perancangan_Konseptual_BigData.md` | **Dokumen Konseptual & Proposal / Bab 1–3 Laporan Akhir Bersih** |
| **FASE 1** | 🟢 `01_Fase1_Persiapan_Environment_HDFS.md` | **Runbook: Download Dataset (Browser/API) & Ingesti HDFS** |
| **FASE 2** | 🟢 `02_Fase2_Setup_Project_dan_Dependencies.md` | **Runbook: Setup Folder Linux, Python venv, & Instalasi Library** |
| **FASE 3** | 🟢 `03_Fase3_ETL_dan_Processing_PySpark.md` | **Runbook: Skrip PySpark, Broadcast Join, & Agregasi 5 Metrik** |
| **FASE 4** | 🟢 `04_Fase4_Ekspor_Output_Coalesce.md` | **Runbook: Coalesce(1), Serving Layer CSV, & Audit Data** |
| **FASE 5** | 🟢 `05_Fase5_Dashboard_Streamlit.md` | **Runbook: Skrip Web UI, KPI Cards, & Spotify Audio Player** |
| **FASE 6** | 🟢 `06_Fase6_Eksekusi_Benchmark_Demo.md` | **Runbook: Skrip run_all.sh, Benchmark, Monitoring, & Demo Dosen** |

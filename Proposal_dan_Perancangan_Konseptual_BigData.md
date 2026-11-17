# PROPOSAL & PERANCANGAN KONSEPTUAL PROYEK AKHIR BIG DATA
## Perancangan Sistem Analisis Skala Besar Riwayat Pemutaran dan Karakteristik Musik (*Music Streaming & User Listening Behavior Analytics*) Berbasis Ekosistem Apache Hadoop dan Apache Spark

---

### Informasi Umum Proyek
* **Mata Kuliah:** Teknologi Big Data
* **Domain Masalah:** *Media Digital, Music Streaming & Recommender/Behavioral Analytics*
* **Tipe Pemrosesan:** *Distributed Batch Processing*
* **Platform & Lingkungan:** Single-Node Cluster (Ubuntu Linux VM / Big Data Environment)
* **Dataset:** Million Song Dataset + Spotify + Last.fm (Kaggle Public Dataset)
* **Sumber Data Resmi:** [Kaggle: Million Song Dataset + Spotify + Last.fm](https://www.kaggle.com/datasets/undefinenull/million-song-dataset-spotify-lastfm)
* **Panduan Implementasi Praktis:** Tersedia lengkap pada modul panduan teknis langkah-demi-langkah terpisah (*Technical Runbooks*: Fase 1 hingga Fase 6).

---

## I. Deskripsi Umum Proyek & Latar Belakang Dataset

### 1.1 Latar Belakang dan Urgensi Masalah
Perkembangan pesat platform *digital streaming* seperti Spotify, Apple Music, dan YouTube Music telah mentransformasi industri musik global menjadi layanan berbasis konsumsi daring berskala masif. Setiap detiknya, jutaan pengguna di seluruh dunia memutar trek lagu, menghasilkan jejak log interaksi (*listening scrobbles*) secara kontinu. Dalam lanskap industri hiburan modern, data konsumsi musik merupakan aset intelijen bisnis krusial yang digunakan untuk:
1. **Analisis Perilaku Pendengar (*User Listening Behavior*):** Memahami kebiasaan dan tingkat loyalitas konsumsi musik audiens melalui akumulasi frekuensi pemutaran (*playcount*).
2. **Kalkulasi Popularitas & Royalti Musisi (*Artist & Track Performance*):** Mengagregasi total pemutaran lagu per musisi secara transparan dan akurat untuk memetakan musisi terpopuler di berbagai segmen.
3. **Analisis Karakteristik Musik & Tren Temporal (*Music Feature & Era Trends*):** Mengidentifikasi hubungan antara karakteristik audio lagu (seperti *danceability*), durasi lagu (*duration_ms*), dan era dekade rilis (*year*) terhadap preferensi pendengar di berbagai kategori *genre* dan *tags*.

Namun, melakukan agregasi dan analisis pada jutaan riwayat interaksi pengguna yang digabungkan (*join*) dengan pustaka metadata lagu yang luas menghadirkan tantangan komputasi berat. Basis data relasional konvensional (RDBMS) mengalami kegagalan skalabilitas ketika menangani tabel transaksi sebesar ini, terutama saat melakukan operasi *cross-table join* dan pengelompokan masif. Oleh karena itu, diperlukan perancangan arsitektur Big Data berbasis komputasi paralel dan terdistribusi menggunakan ekosistem Apache Hadoop dan Apache Spark untuk mengeksekusi *pipeline* analitik ini secara efisien, andal, dan *fault-tolerant*.

---

### 1.2 Metadata & Penjelasan Sumber Dataset
Dataset publik yang digunakan bersumber dari repositori Kaggle (**Million Song Dataset + Spotify + Last.fm** yang dikurasi oleh *UndefineNull*). Dataset ini merupakan integrasi komprehensif antara:
* **The Echo Nest / Million Song Dataset (MSD) Taste Profile:** Sebagai sumber riwayat transaksi interaksi pengguna (*implicit feedback*).
* **Last.fm API:** Sebagai sumber *social tagging* dan metadata komunitas pendengar.
* **Spotify Web API:** Sebagai sumber atribut audio digital resmi, identitas trek Spotify, dan sampel URL pemutar audio.

Dataset ini terdiri dari dua berkas data utama dengan rincian metadata sebagai berikut:

#### A. File Transaksional: `User Listening History.csv`
* **Ukuran File Mentah:** $\approx 602{,}52\text{ MB}$
* **Jumlah Baris Data (*Volume*):** $\approx 9.711.301$ baris log transaksi pemutaran (*listening events*).
* **Fungsi Sistem:** Bertindak sebagai tabel fakta transaksional (*fact table*) yang merekam jejak interaksi implisit antara pengguna terdaftar dengan lagu yang didengarkan pada platform.

Tabel ini terdiri dari **3 kolom utama**:

| Nama Kolom | Tipe Data Asli | Deskripsi & Fungsi Teknis Sesuai Dataset Kaggle |
| :--- | :--- | :--- |
| `track_id` | String / Alphanumeric | Kode identitas unik trek lagu dalam format Million Song Dataset (MSD ID, contoh: `TRMMMKD128F4252E9D`). Kolom ini bertindak sebagai **Foreign Key / Join Key** yang menghubungkan riwayat pemutaran pengguna dengan informasi detail lagu pada tabel metadata musik. |
| `user_id` | String / 40-char Hash | Kode identifikasi unik pengguna anonim yang terenkripsi dalam format hash 40 karakter heksadesimal (berasal dari *Taste Profile subset*). Kolom ini merepresentasikan entitas individu pendengar untuk analisis segmentasi perilaku dan identifikasi pengguna teraktif (*power listeners*). |
| `playcount` | Integer | Jumlah atau frekuensi kumulatif berapa kali seorang pengguna tertentu telah mendengarkan/memutar (*scrobbled*) trek lagu tersebut. Kolom ini menjadi metrik numerik utama (*primary weight metric*) untuk mengukur tingkat popularitas lagu dan preferensi musik pengguna. |

#### B. File Dimensi / Metadata: `Music Info.csv`
* **Ukuran File Mentah:** $\approx 14{,}99\text{ MB}$
* **Jumlah Baris Data (*Volume*):** $\approx 50.683$ baris data unik lagu (*track catalog*).
* **Fungsi Sistem:** Bertindak sebagai tabel dimensi (*dimension table*) yang memuat katalog pustaka lagu, informasi musisi, klasifikasi genre dan tag komunitas, tahun rilis, durasi audio, identitas Spotify, serta skor akustik kelayakan berdansa.

Sesuai rancangan arsitektur data berefisiensi tinggi, sistem menerapkan teknik **Feature Pruning / Column Projection** pada Apache Spark dengan **hanya memilih dan memproses 10 kolom paling penting** dari puluhan kolom yang ada pada berkas aslinya:

| No | Nama Kolom Terpilih | Tipe Data Asli | Kategori Atribut | Deskripsi & Fungsi Teknis Sesuai Dataset Kaggle |
| :---: | :--- | :--- | :--- | :--- |
| 1 | `track_id` | String | Identifier | **Primary Key** unik lagu berformat MSD ID. Berfungsi sebagai kunci utama pencocokan relasi (*hash join key*) dengan tabel `User Listening History.csv`. |
| 2 | `name` | String | Track Metadata | Judul resmi trek lagu (*song title*). Digunakan sebagai label teks utama dalam penyajian laporan, tabel analitik, dan visualisasi *dashboard*. |
| 3 | `artist` | String | Track Metadata | Nama musisi, penyanyi, atau grup band pembawa lagu. Digunakan sebagai entitas pengelompokan (*grouping*) untuk menghitung akumulasi total pemutaran per artis. |
| 4 | `spotify_preview_url` | String | Multimedia URL | Tautan URL langsung (*direct audio stream*) berdurasi 30 detik dari Spotify API. Memungkinkan fitur interaktif pemutar cuplikan lagu langsung pada antarmuka *dashboard* Streamlit. |
| 5 | `spotify_id` | String | External ID | Kode identitas resmi lagu pada ekosistem Spotify (kode unik *base-62* sepanjang 22 karakter). Digunakan untuk integritas relasi referensi ke layanan Spotify. |
| 6 | `tags` | String | Social Tags | Kumpulan label deskriptor dan sub-genre dari komunitas pendengar Last.fm (format *comma-separated string*, contoh: `"classic rock, 70s, guitar"`). Digunakan untuk eksplorasi nuansa musik dan analisis kata kunci tren. |
| 7 | `genre` | String | Categorical | Kategori genre musik utama tingkat tinggi (*broad genre classification*, contoh: *Rock, Pop, Electronic, Jazz, Hip-Hop*). Digunakan untuk segmentasi dan perbandingan performa antar genre. |
| 8 | `year` | Integer | Temporal Data | Tahun resmi peluncuran lagu dari database MSD (berupa tahun 4 digit, misalnya 1982, 2005; nilai `0` mengindikasikan tahun rilis tidak tercatat/missing). Digunakan untuk analisis tren musik lintas era atau dekade. |
| 9 | `duration_ms` | Integer / Double | Audio Metric | Durasi panjang pemutaran trek lagu dalam satuan milidetik (*milliseconds*). Digunakan untuk menganalisis kecenderungan durasi lagu yang paling disukai pendengar. |
| 10 | `danceability` | Double / Float | Audio Feature | Skor musikalitas kelayakan berdansa dari algoritma audio Spotify (berkisar antara `0.0` hingga `1.0`). Mengukur seberapa cocok lagu untuk digunakan menari berdasarkan tempo, stabilitas ritme, kekuatan ketukan (*beat strength*), dan keteraturan keseluruhan. |

#### C. Integrasi Relasional Antar-Dataset (*Data Join Strategy*)
Kedua berkas data di atas membentuk struktur *star schema* sederhana di mana kolom `track_id` menjadi jembatan relasi kunci:
$$\text{User Listening History}\ (\approx 9{,}71\text{ Juta Baris}) \underset{\text{track\_id}}{\bowtie} \text{Music Info}\ (\approx 50{,}68\text{ Ribu Baris})$$

Melalui operasi penggabungan (*join*) ini, setiap baris log riwayat pemutaran pengguna diperkaya (*enriched*) dengan informasi judul lagu, musisi, kategori genre, label tag Last.fm, tahun rilis, durasi, cuplikan audio, serta skor *danceability*. Integrasi ini memungkinkan sistem menjawab berbagai pertanyaan bisnis dan analitik, seperti:
* *Musisi dan genre apa yang memiliki akumulasi volume pemutaran tertinggi secara global?*
* *Apakah lagu dengan tingkat danceability tinggi (> 0.7) cenderung mendapatkan frekuensi pemutaran yang lebih masif dibandingkan lagu dengan danceability rendah?*
* *Bagaimana pergeseran preferensi durasi rata-rata lagu (`duration_ms`) dan tahun peluncuran (`year`) terhadap tingkat konsumsi musik pendengar modern?*

---

### 1.3 Justifikasi Skala Data (*Big Data Readiness & RDBMS Inadequacy*)
Terdapat justifikasi teknis mengapa kasus ini merupakan representasi masalah Big Data nyata dan tidak efisien jika diselesaikan menggunakan sistem basis data relasional konvensional (Single-Node RDBMS seperti MySQL atau PostgreSQL):

1. **Volume Transaksi yang Mencapai $\approx 10$ Juta Baris:**
   Operasi pembacaan, validasi, dan agregasi grup (*GROUP BY artist, SUM(playcount)*) pada tabel log $\approx 9{,}71$ juta baris memerlukan komputasi yang sangat intensif. Pada RDBMS tradisional, operasi `GROUP BY` dan `ORDER BY` pada skala ini memicu pembuatan tabel sementara di piringan (*temporary disk tables*) ketika kapasitas memori *buffer pool* RAM terlampaui, menyebabkan penurunan performa drastis akibat *disk I/O thrashing*.
2. **Eliminasi Bottleneck Join Melalui *Broadcast Hash Join*:**
   Menggabungkan tabel transaksional 9,71 juta baris dengan tabel metadata 50 ribu baris pada RDBMS tradisional membutuhkan alokasi indeks B-Tree yang besar dan memakan waktu kueri hitungan menit hingga puluhan menit. Sebaliknya, ekosistem Apache Spark mampu melakukan teknik optimasi **Broadcast Hash Join**, di mana tabel dimensi metadata musik disalin dan disebarkan (*broadcast*) ke setiap memori eksekutor, mengubah kompleksitas pencarian data menjadi operasi *in-memory lookup* instan $\mathcal{O}(1)$ tanpa memerlukan pertukaran data (*shuffle*) pada 9,71 juta baris transaksi di jaringan klaster.
3. **Ketidakfleksibelan Penanganan *Schema-on-Read* & Variabilitas Kolom:**
   Data log musik memuat kolom teks semi-terstruktur (seperti `tags` yang berisi deretan kata kunci beragam tanpa normalisasi 3NF) serta kolom `year` bernilai 0. RDBMS menuntut *schema strictness* yang kaku, sedangkan *distributed engine* seperti PySpark mendukung pemrosesan tipe semi-terstruktur secara elastis menggunakan paradigma *schema-on-read*.
4. **Skalabilitas Horizontal (*Scale-Out*):**
   RDBMS bersandar pada *vertical scaling* (meningkatkan spesifikasi prosesor dan memori server tunggal) yang sangat mahal dan memiliki batas fisik (*hardware limit*). Ekosistem Hadoop dan Spark dirancang secara *native* untuk *horizontal scaling* (menambah klaster node komoditas), sehingga jika volume log bertambah dari 9,7 juta menjadi ratusan juta baris, sistem cukup menambah node pekerja tanpa mengubah arsitektur sistem.

---

## II. Komponen Wajib Proyek

### 2.1 Justifikasi Karakteristik Big Data (The 3V's)

Berdasarkan pedoman teknis mata kuliah, proyek ini memenuhi kriteria fundamental Big Data (3V) secara terukur dan spesifik:

```
                            KRITERIA 3V PROYEK
   ┌──────────────────────────────────────────────────────────────────┐
   │                                                                  │
   │  [VOLUME]    ~9.711.301 Baris Transaksi Log Listening History   │
   │              ~602.52 MB (File Log) + ~14.99 MB (Metadata)        │
   │              Total raw input mendekati ~1 GB teks mentah         │
   │                                                                  │
   │  [VELOCITY]  Batch Processing periodik (Rekap Harian / EoD)      │
   │              Agregasi jutaan data in-memory via PySpark DAG      │
   │              Menghindari bottleneck latency disk RDBMS konvensional│
   │                                                                  │
   │  [VARIETY]   Kombinasi data transaksi numerik (playcount, ID)    │
   │              dengan skor audio Spotify (danceability), waktu     │
   │              (year, duration_ms), tag Last.fm, dan URL audio     │
   │                                                                  │
   └──────────────────────────────────────────────────────────────────┘
```

#### 1. Volume (Ukuran Data)
* **Kuantitas Rekaman:** Sistem memproses data riwayat interaksi pengguna sebanyak **9.711.301 baris rekaman** dan katalog lagu sebanyak **50.683 baris rekaman**.
* **Dimensi Ukuran:** Total volume berkas mentah sebelum dekompresi dan transformasi adalah sebesar $\approx 617{,}51\text{ MB}$. Pada tahap eksekusi dalam memori Spark (*uncompressed deserialized in-memory DataFrame representation*), representasi objek data mengembang hingga $2\text{--}3\times$ lipat ukuran berkas disk ($\approx 1{,}5\text{ GB}-2\text{ GB}$ alokasi memori).
* **Implikasi Arsitektural:** Memerlukan sistem penyimpanan blok terdistribusi (Hadoop HDFS) yang membagi berkas menjadi blok-blok 128 MB untuk memungkinkan pembacaan paralel oleh banyak *executor core*.

#### 2. Velocity (Kecepatan dan Dinamika Pemrosesan)
* **Sifat Pemrosesan:** Proyek ini mengimplementasikan paradigma **Batch Processing Skala Besar**.
* **Karakteristik Aliran Data:** Dalam konteks platform *streaming* musik digital, jutaan transaksi log pemutaran dikumpulkan secara periodik (misalnya log harian atau *End-of-Day Batch Job*). Sistem bertugas mengonsolidasikan jutaan baris log pemutaran harian tersebut untuk memperbarui statistik tren, peringkat tangga lagu (*charts*), dan bobot preferensi pengguna.
* **Performa Eksekusi:** Berkat mesin *in-memory computing* Apache Spark yang menggunakan arsitektur *Directed Acyclic Graph* (DAG), pemrosesan agregasi 9,71 juta baris data dapat diselesaikan dalam hitungan puluhan detik hingga hitungan menit, mengungguli komputasi MapReduce klasik maupun kueri RDBMS *disk-bound*.

#### 3. Variety (Keragaman dan Heterogenitas Struktur Data)
* **Struktur Transaksional Bersih (Terstruktur):** Kolom `track_id`, `user_id`, dan `playcount` yang bersifat terstruktur skalar.
* **Fitur Sinyal Digital Kontinu (Kontinu Numerik):** Karakteristik akustik dari algoritma Spotify berupa metrik `danceability` (skala 0.0 - 1.0) bertipe *floating-point* kontinu.
* **Fitur Temporal & Fisik Audio (Diskrit Numerik):** Kolom tahun rilis `year` (tahun 4 digit) dan panjang durasi pemutaran lagu `duration_ms` (milidetik).
* **Data Kategorikal & Semi-Terstruktur Teks (Kategorikal / Tags):** Kolom `genre` (kategori umum musik) serta kolom `tags` dari Last.fm yang memuat deretan kata kunci bebas tidak beraturan (*string comma-separated*) yang merepresentasikan persepsi komunitas pendengar.
* **Data Referensi Multimedia (Unstructured Pointers):** URL *audio preview* (`spotify_preview_url`) dan `spotify_id` yang menghubungkan rekaman data tabel dengan objek media audio streaming eksternal.

---

### 2.2 Karakteristik Data & Sifat Pemrosesan
* **Tipe Data & Sumber Data:** Dataset bersifat publik (*Public Research Dataset*) yang diperoleh dari repositori Kaggle (*Million Song Dataset + Spotify + Last.fm*). Format asal berkas adalah *Comma-Separated Values* (CSV) dengan enkoding karakter UTF-8.
* **Sifat Pemrosesan (Batch Processing):** 
  Sistem ini menerapkan **Batch Processing**, yakni pemrosesan seluruh data transaksi historis dalam volume masif secara sekaligus (*offline computation*). Pendekatan *batch* sangat ideal untuk kasus intelijen bisnis musik, di mana akurasi agregasi global, analisis korelasi fitur audio, dan perhitungan peringkat musisi memerlukan cakupan seluruh data historis untuk meminimalkan anomali sampel kecil.

---

## III. Arsitektur Solusi (*Solution Architecture*)

Perancangan arsitektur sistem pada proyek ini mengadopsi pendekatan **Layered Architecture** (Arsitektur Berlapis) yang memisahkan secara modular peran *Ingestion*, *Distributed Storage*, *Distributed Processing*, *Output Storage*, hingga *Serving / Visualization Layer*. Pendekatan ini menjamin keandalan sistem (*reliability*), kemudahan pemeliharaan (*maintainability*), dan pemisahan beban kerja (*separation of concerns*).

### 3.1 Diagram Aliran Data Hulu ke Hilir (*End-to-End Pipeline*)

Aliran data dari masukan berkas mentah hingga antarmuka visual disajikan pada diagram berikut:

```mermaid
flowchart LR
    subgraph S1["1. Data Source & Ingestion"]
        DS1["Music Info.csv<br/>(14.99 MB / 10 Kolom Terpilih)"]
        DS2["User Listening History.csv<br/>(602.52 MB / 9.71M Rows / 3 Kolom)"]
        CLI["HDFS Command Line Client"]
        DS1 --> CLI
        DS2 --> CLI
    end

    subgraph S2["2. Distributed Storage Layer"]
        HDFS[("Hadoop Distributed File System<br/>(HDFS Data Lake Storage)")]
        CLI --> HDFS
    end

    subgraph S3["3. Processing Engine (Apache Spark / PySpark)"]
        SPARK["PySpark Session<br/>(In-Memory Optimization)"]
        LOAD["Parallel CSV Reader<br/>(Projection 10 & 3 Kolom)"]
        CLEAN["Data Cleansing &<br/>Type Casting (year, duration, danceability)"]
        JOIN["Broadcast Join<br/>ON track_id"]
        AGG["Agregasi Metrik Musik<br/>(Artist, Genre, Year, Audio)"]
        
        HDFS --> SPARK
        SPARK --> LOAD --> CLEAN --> JOIN --> AGG
    end

    subgraph S4["4. Output Serving Storage"]
        COAL["Partition Coalescence<br/>(coalesce(1))"]
        LOCAL[("Local Analytical Serving Store<br/>(Direktori File CSV Ringkas)")]
        AGG --> COAL --> LOCAL
    end

    subgraph S5["5. Interactive Visualization"]
        ST["Streamlit Web App<br/>(dashboard_music.py)"]
        UI["Web Dashboard UI<br/>(KPI Cards, Leaderboards, Audio Player)"]
        LOCAL --> ST --> UI
    end

    style HDFS fill:#ff9900,stroke:#333,stroke-width:2px,color:#000
    style SPARK fill:#e25a19,stroke:#333,stroke-width:2px,color:#fff
    style ST fill:#ff4b4b,stroke:#333,stroke-width:2px,color:#fff
    style UI fill:#2ecc71,stroke:#333,stroke-width:2px,color:#fff
```

---

### 3.2 Penjelasan Rinci Lapisan Arsitektur (*Layer Breakdown*)

#### 1. Data Source & Ingestion Layer
* **Mekanisme Ingesti:** Berkas mentah `User Listening History.csv` dan `Music Info.csv` yang diunduh dari repositori Kaggle dipindahkan dari penyimpanan lokal sistem operasi menuju ke klaster HDFS melalui utilitas klien Hadoop.
* **Peran HDFS:** HDFS bertindak sebagai *Data Lake* terpusat. Berkas data log transaksi $\approx 602{,}52\text{ MB}$ secara otomatis dipartisi menjadi blok-blok penyimpanan terdistribusi (ukuran *default block* 128 MB), menjamin ketersediaan data tinggi (*high availability*) serta memungkinkan pembacaan paralel multi-partisi oleh mesin komputasi.

#### 2. Processing Layer (Apache Spark / PySpark Engine)
Lapisan ini merupakan pusat kekuatan komputasi sistem yang mengeksekusi logika analitik terdistribusi dengan tahapan transformasi konseptual:
* **Selective Projection (Column Pruning):** Spark membaca berkas secara paralel dari HDFS dan secara selektif hanya memproyeksikan **10 kolom target pada `Music Info.csv`** dan **3 kolom pada `User Listening History.csv`**, mereduksi konsumsi memori eksekutor secara signifikan.
* **Data Cleansing & Type Casting:** Memvalidasi integritas data, menghapus baris bernilai null pada kolom identitas utama (`track_id`, `user_id`), memfilter nilai anomali pemutaran, serta menyelaraskan tipe data numerik (*integer* dan *double*).
* **Optimized Broadcast Hash Join:** Menggabungkan data transaksi pemutaran dengan pustaka katalog lagu berdasarkan kolom kunci `track_id`. Karena ukuran tabel metadata musik ($\approx 50.000$ baris) relatif ringkas, Spark menyebarkan (*broadcast*) tabel ini ke seluruh memori *worker node*, sehingga proses pencocokan data transaksi 9,71 juta baris berjalan secara *in-memory* tanpa menimbulkan *data shuffling* melalui jaringan.
* **Analytical Aggregation:** Menghasilkan 5 ringkasan statistik makro: peringkat musisi terpopuler (*Top Artists*), katalog 100 lagu teratas (*Top Tracks*), performa konsumsi per genre, tren konsumsi lintas dekade rilis lagu (*Year Trends*), dan korelasi tingkat kelayakan berdansa (*Danceability*).

#### 3. Output Storage Layer
* **Konsolidasi Partisi (*Coalesce Operation*):**
  Setelah pemrosesan analitik selesai di memori klaster Spark, hasil agregasi yang berukuran tereduksi dikonsolidasi menggunakan operasi `coalesce(1)` untuk menyatukan pecahan partisi data memori menjadi satu berkas data fisik CSV per kelompok analisis.
* **Tujuan Arsitektural:** Berbeda dengan data mentah yang tersimpan dalam format terdistribusi di HDFS, data hasil agregasi akhir diekspor ke sistem berkas lokal (*Local Filesystem*). Hal ini menyederhanakan arsitektur penyaji data (*serving layer*), sehingga aplikasi *dashboard* visual dapat membaca berkas hasil dengan latensi sangat rendah (*sub-second query response*) tanpa perlu menginisialisasi konektor HDFS/Spark yang berat setiap kali pengguna berinteraksi dengan antarmuka web.

#### 4. Visualization Layer (Streamlit Interactive Web Dashboard)
Lapisan antarmuka pengguna dibangun menggunakan kerangka kerja Streamlit yang membaca berkas CSV hasil olahan dari direktori lokal dan mentransformasikannya menjadi visualisasi interaktif:
* **Executive Metric Cards:** Menampilkan ringkasan eksekutif makro: Total Transaksi Pemutaran ($\approx 9{,}71\text{ Juta}$), Akumulasi *Playcount* Global, Total Artis Unik, dan Total Trek Aktif.
* **Top Artist & Track Leaderboards:** Grafik batang interaktif yang memvisualisasikan artis dan trek lagu dengan frekuensi pemutaran tertinggi.
* **Interactive Filtering:** Pengguna dapat memfilter visualisasi berdasarkan kategori `genre`, rentang tahun rilis (`year`), nama artis, atau *slider* skor `danceability`.
* **Music Duration & Feature Analysis:** Visualisasi diagram donat dan diagram batang untuk melihat relasi antara `duration_ms`, `danceability`, dan tingkat popularitas lagu.
* **Embedded Spotify Audio Preview Player:** Widget audio player pemutar klip musik 30 detik memanfaatkan kolom `spotify_preview_url` untuk mendengarkan cuplikan trek-trek populer secara langsung.

---

## IV. Tech Stack (Teknologi yang Digunakan)

Pemilihan tumpukan teknologi (*technology stack*) dalam proyek ini didasarkan pada keselarasan fungsi, efisiensi eksekusi data masif, dan standar industri rekayasa Big Data:

```
┌────────────────────────────────────────────────────────────────────────┐
│                          TECH STACK MATRIX                             │
├─────────────────────┬──────────────────────────┬───────────────────────┤
│ Komponen Arsitektur │ Perangkat Lunak / Tools  │ Peran Spesifik        │
├─────────────────────┼──────────────────────────┼───────────────────────┤
│ Distributed Storage │ Apache Hadoop HDFS       │ Penyimpanan Data Lake │
│ Processing Engine   │ Apache Spark / PySpark   │ Komputasi Paralel ETL │
│ Scripting & Driver  │ Python 3.10+ / Pandas    │ Orkes & Manipulasi    │
│ Visualization       │ Streamlit                │ Dashboard Interaktif  │
│ Plotting Libraries  │ Plotly / Altair / Seaborn│ Grafik & Visual Data  │
│ Infrastructure      │ Linux Ubuntu (Single-VM) │ Lingkungan Eksekusi   │
└─────────────────────┴──────────────────────────┴───────────────────────┘
```

### 1. Apache Hadoop HDFS (*Hadoop Distributed File System*)
* **Versi/Ekosistem:** Apache Hadoop 3.3.x.
* **Peran Teknis:** Lapisan penyimpanan terdistribusi (*Storage Layer / Data Lake*).
* **Alasan Pemilihan:** 
  * HDFS mampu mengelola berkas data besar dengan membaginya ke dalam blok-blok fisik dan menyediakan redundansi melalui mekanisme replikasi data.
  * Mendukung *high-throughput data access* yang dioptimalkan untuk pola baca berkas masif (*sequential streaming reads*) oleh mesin komputasi seperti Apache Spark.

### 2. Apache Spark & PySpark (*Unified In-Memory Analytics Engine*)
* **Versi/Ekosistem:** Apache Spark 3.5.x dengan pustaka PySpark.
* **Peran Teknis:** Mesin pemrosesan analitik terdistribusi (*Processing Layer*).
* **Alasan Pemilihan:**
  * **In-Memory Computation:** Mengeliminasi operasi *disk write/read* antar tahapan transformasi seperti pada MapReduce klasik, meningkatkan kecepatan komputasi hingga $10\text{--}100\times$ lebih cepat.
  * **Spark Catalyst Optimizer:** Mengoptimalkan rencana eksekusi kueri secara otomatis (termasuk *filter pushdown*, *projection pruning*, dan pemilihan algoritma *join* otomatis seperti *Broadcast Hash Join*).
  * **Pustaka PySpark API:** Menyediakan antarmuka bahasa Python yang fleksibel, ekspresif, dan mudah diintegrasikan dengan pustaka data science modern.

### 3. Python 3 & Pandas
* **Peran Teknis:** Bahasa pemrograman utama untuk logika pemrosesan PySpark dan manipulasi data pada lapisan visualisasi *serving*.
* **Alasan Pemilihan:** Python merupakan standar *de-facto* dalam rekayasa data dan analitik Big Data. Pandas digunakan pada tahap akhir oleh Streamlit untuk membaca berkas CSV hasil agregasi Spark yang sudah berukuran kompak.

### 4. Streamlit Web Framework
* **Peran Teknis:** Antarmuka visualisasi pengguna interaktif (*Visualization Layer*).
* **Alasan Pemilihan:**
  * Mengubah skrip analisis Python menjadi aplikasi web interaktif *full-stack* secara cepat tanpa memerlukan pengembangan *frontend* JavaScript/HTML/CSS yang rumit.
  * Memiliki integrasi bawaan (*native*) dengan pustaka visualisasi grafik modern (Plotly, Altair, Matplotlib) serta mendukung komponen audio HTML5 untuk memutar URL sampel lagu Spotify.

### 5. Lingkungan Komputasi: Linux Virtual Machine (Single-Node Cluster)
* **Sistem Operasi:** Ubuntu Server / Desktop LTS 64-bit.
* **Alasan Pemilihan:** Sistem operasi keluarga Unix/Linux merupakan lingkungan produksi standar untuk ekosistem Hadoop dan Spark, menyediakan manajemen memori JVM yang stabil, perizinan berkas POSIX, dan dukungan utilitas CLI yang tangguh.

---

## V. Rencana Implementasi & Metodologi Eksekusi

Alur kerja implementasi proyek dibagi ke dalam 6 fase terstruktur dan bertahap dari hulu ke hilir:

```mermaid
flowchart TD
    A["Fase 1: Persiapan Environment & Ingesti HDFS"] --> B["Fase 2: Perancangan Skrip ETL & Setup Dependencies"]
    B --> C["Fase 3: Optimasi Eksekusi & Agregasi Metrik Spark"]
    C --> D["Fase 4: Ekspor Data ke Output Store (Coalesce)"]
    D --> E["Fase 5: Pembangunan Dashboard Interaktif Streamlit"]
    E --> F["Fase 6: Evaluasi, Benchmarking, & Dokumentasi"]
```

1. **Fase 1: Persiapan Environment & Ingesti HDFS**
   * Menginisialisasi cluster Hadoop HDFS (verifikasi daemons NameNode, DataNode melalui perintah `jps`).
   * Mengunggah berkas mentah `User Listening History.csv` dan `Music Info.csv` dari lingkungan penyimpanan lokal ke direktori kerja HDFS.
   *(Panduan praktis lengkap: Modul Fase 1)*
2. **Fase 2: Perancangan Skrip ETL & Setup Dependencies**
   * Mempersiapkan lingkungan kerja terisolasi menggunakan *Python Virtual Environment*.
   * Menginstal pustaka ekosistem Big Data (`pyspark`, `pandas`, `streamlit`, `plotly`).
   * Memvalidasi komunikasi antara Python driver dan runtime JVM.
   *(Panduan praktis lengkap: Modul Fase 2)*
3. **Fase 3: Optimasi Eksekusi & Agregasi Metrik Spark**
   * Menerapkan teknik *Broadcast Hash Join* antara tabel riwayat pemutaran dan tabel metadata lagu berdasarkan kunci `track_id`.
   * Melakukan reduksi fitur pada `Music Info.csv` dengan memfilter hanya 10 kolom terpilih dan 3 kolom pada riwayat transaksi.
   * Menghitung metrik-metrik analitik: pemutaran akumulatif per artis, per genre, per dekade rilis (`year`), serta analisis korelasi durasi (`duration_ms`) dan kelayakan berdansa (`danceability`).
   *(Panduan praktis lengkap: Modul Fase 3)*
4. **Fase 4: Ekspor Data ke Output Store (Coalesce)**
   * Menggunakan operasi `coalesce(1)` untuk menyatukan partisi Spark menjadi satu berkas CSV konsolidasi per kelompok analisis pada direktori lokal.
   * Melakukan audit integritas data hasil ekspor menggunakan skrip validasi.
   *(Panduan praktis lengkap: Modul Fase 4)*
5. **Fase 5: Pembangunan Dashboard Interaktif Streamlit**
   * Membangun antarmuka interaktif yang membaca data agregat secara lokal dengan latensi sub-detik.
   * Menyusun filter dinamis genre, slider rentang tahun dan danceability, kartu metrik statistik, grafik batang, serta pemutar klip musik Spotify.
   *(Panduan praktis lengkap: Modul Fase 5)*
6. **Fase 6: Evaluasi, Benchmarking, & Dokumentasi Akhir**
   * Mengintegrasikan seluruh pipeline menggunakan skrip otomasi satu-klik.
   * Melakukan pencatatan waktu komputasi pemrosesan Spark (*execution benchmark*) dan throughput baris per detik.
   * Menyusun dokumentasi laporan teknis akhir dan persiapan demonstrasi langsung.
   *(Panduan praktis lengkap: Modul Fase 6)*

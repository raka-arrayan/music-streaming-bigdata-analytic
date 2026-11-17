# FASE 3: PIPELINE ETL, BROADCAST JOIN, DAN ANALISIS METRIK DENGAN PYSPARK
## Panduan Teknis Langkah-demi-Langkah (*Hands-On Runbook*)

---

### Ringkasan Fase 3
Fase ini merupakan **jantung pemrosesan data (Core Processing Engine)** dari seluruh proyek. Pada tahap ini, Anda akan menulis dan mengeksekusi skrip utama Apache Spark (`processing_music.py`) yang bertugas:
1. Menginisialisasi `SparkSession` teroptimasi untuk pemrosesan skala besar.
2. Membaca $\approx 9{,}71$ juta baris log riwayat pemutaran dan $\approx 50.000$ baris metadata musik dari Hadoop HDFS secara paralel.
3. Melakukan **Column Projection / Feature Pruning** (memilih 10 kolom target pada metadata dan 3 kolom pada log riwayat).
4. Menjalankan operasi **Optimized Broadcast Hash Join** (menghubungkan tabel log masif dengan tabel metadata menggunakan kunci relasi `track_id` tanpa *data shuffling* berat).
5. Mengagregasi 5 kelompok metrik analitik musik utama.
6. Menyiapkan hasil data untuk diekspor ke lapisan penyimpanan penyaji (*serving layer*).

---

## 1. Spesifikasi Kolom Data yang Diproses

Sesuai dengan arsitektur proyek, sistem hanya memuat dan memproses kolom-kolom kunci berikut:

```
┌────────────────────────────────────────────────────────────────────────┐
│                   SKEMA FITUR TERPILIH DI SPARK                        │
├───────────────────────────────┬────────────────────────────────────────┤
│ Tabel Sumber                  │ Kolom Terpilih (Total: 13 Kolom)       │
├───────────────────────────────┼────────────────────────────────────────┤
│ User Listening History.csv    │ 1. track_id (Join Key)                 │
│ (~602 MB / ~9.71 Juta Baris)  │ 2. user_id                             │
│                               │ 3. playcount                           │
├───────────────────────────────┼────────────────────────────────────────┤
│ Music Info.csv                │ 1. track_id (Primary Key)              │
│ (~15 MB / ~50 Ribu Baris)     │ 2. name                                │
│                               │ 3. artist                              │
│                               │ 4. spotify_preview_url                 │
│                               │ 5. spotify_id                          │
│                               │ 6. tags                                │
│                               │ 7. genre                               │
│                               │ 8. year                                │
│                               │ 9. duration_ms                         │
│                               │ 10. danceability                       │
└───────────────────────────────┴────────────────────────────────────────┘
```

---

## 2. Bedah Logika & Perintah SQL JOIN

### Mengapa Menggunakan *Broadcast Hash Join*?
Dalam distributed computing, menggabungkan tabel besar ($\approx 602\text{ MB}$, 9,71 juta baris) dengan tabel lain secara konvensional (*Sort-Merge Join*) akan memaksa Spark membagi ulang (*shuffle*) data melalui jaringan klaster, yang memicu latensi tinggi dan potensi *Out of Memory*. 

Karena tabel `Music Info.csv` ukurannya hanya $\approx 14{,}99\text{ MB}$ (di bawah ambang batas memori Spark), Spark dapat menyalin (*broadcast*) tabel metadata ini ke seluruh *worker core*. Dengan begitu, setiap *worker* mencocokkan riwayat pengguna secara lokal di RAM dengan kompleksitas $\mathcal{O}(1)$.

### Dua Cara Menjalankan Perintah JOIN di Spark:

#### A. Menggunakan PySpark DataFrame API (Direkomendasikan)
```python
from pyspark.sql.functions import broadcast

df_joined = df_history.join(
    broadcast(df_music_clean),
    on="track_id",
    how="inner"
)
```

#### B. Menggunakan Spark SQL Query (ANSI SQL)
```python
df_history.createOrReplaceTempView("listening_history")
df_music_clean.createOrReplaceTempView("music_info")

df_joined = spark.sql("""
    SELECT /*+ BROADCAST(m) */
        h.track_id,
        h.user_id,
        h.playcount,
        m.name,
        m.artist,
        m.genre,
        m.tags,
        m.year,
        m.duration_ms,
        m.danceability,
        m.spotify_preview_url
    FROM listening_history h
    INNER JOIN music_info m ON h.track_id = m.track_id
""")
```

---

## 3. Penulisan Skrip Pemrosesan Lengkap (`processing_music.py`)

Jalankan perintah berikut di terminal Linux untuk membuat file skrip `processing_music.py` di dalam folder `~/music_bigdata_project/scripts/`:

```bash
cat << 'EOF' > ~/music_bigdata_project/scripts/processing_music.py
#!/usr/bin/env python3
# ==============================================================================
# PROYEK AKHIR TEKNOLOGI BIG DATA
# Skrip ETL, Broadcast Join, dan Agregasi Analitik Musik
# Mengolah Dataset: Million Song Dataset + Spotify + Last.fm dari Hadoop HDFS
# ==============================================================================

import sys
import time
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)
from pyspark.sql.functions import (
    col, sum as _sum, avg as _avg, count as _count, 
    countDistinct, desc, round as _round, when, floor, broadcast
)

def main():
    start_time = time.time()
    print("=" * 80)
    print("   MEMULAI PIPELINE PEMROSESAN BIG DATA MUSIK DENGAN APACHE SPARK")
    print("=" * 80)

    # --------------------------------------------------------------------------
    # 1. INISIALISASI SPARK SESSION
    # --------------------------------------------------------------------------
    print("\n[*] Langkah 1: Menginisialisasi SparkSession teroptimasi...")
    spark = SparkSession.builder \
        .appName("Music_Streaming_BigData_Analytics") \
        .config("spark.driver.memory", "4g") \
        .config("spark.executor.memory", "4g") \
        .config("spark.sql.shuffle.partitions", "200") \
        .config("spark.sql.autoBroadcastJoinThreshold", str(50 * 1024 * 1024)) \
        .getOrCreate()

    # Set level log agar terminal bersih dari informasi debug berlebih
    spark.sparkContext.setLogLevel("WARN")
    print(f"[SUCCESS] SparkSession Aktif! Versi Spark: {spark.version}")

    # --------------------------------------------------------------------------
    # 2. DEFINISI PATH HDFS & SKEMA DATA (SCHEMA ENFORCEMENT)
    # --------------------------------------------------------------------------
    # Path HDFS data mentah
    HDFS_HISTORY_PATH = "hdfs://localhost:9000/user/bigdata/music_project/raw/User Listening History.csv"
    HDFS_MUSIC_PATH   = "hdfs://localhost:9000/user/bigdata/music_project/raw/Music Info.csv"
    
    # Path lokal untuk penyimpanan hasil ekspor
    LOCAL_OUTPUT_BASE = "file:///home/ubuntu/music_bigdata_project/output"

    print("\n[*] Langkah 2: Membaca dataset dari HDFS...")
    
    # Membaca User Listening History (~602 MB, ~9.71 juta baris)
    print(f"    - Membaca: {HDFS_HISTORY_PATH}")
    df_history_raw = spark.read \
        .option("header", "true") \
        .csv(HDFS_HISTORY_PATH)

    # Membaca Music Info (~15 MB, ~50 ribu baris)
    print(f"    - Membaca: {HDFS_MUSIC_PATH}")
    df_music_raw = spark.read \
        .option("header", "true") \
        .csv(HDFS_MUSIC_PATH)

    # --------------------------------------------------------------------------
    # 3. FEATURE PRUNING & TYPE CASTING
    # --------------------------------------------------------------------------
    print("\n[*] Langkah 3: Melakukan Feature Pruning (Seleksi Kolom) & Type Casting...")

    # A. Seleksi 3 kolom transaksional User Listening History
    df_history = df_history_raw.select(
        col("track_id").cast(StringType()),
        col("user_id").cast(StringType()),
        col("playcount").cast(IntegerType())
    ).filter(
        col("track_id").isNotNull() & 
        col("user_id").isNotNull() & 
        (col("playcount") > 0)
    )

    # B. Seleksi 10 kolom terpilih Music Info
    target_10_columns = [
        "track_id", "name", "artist", "spotify_preview_url", 
        "spotify_id", "tags", "genre", "year", "duration_ms", "danceability"
    ]
    
    df_music = df_music_raw.select([col(c) for c in target_10_columns]) \
        .select(
            col("track_id").cast(StringType()),
            col("name").cast(StringType()),
            col("artist").cast(StringType()),
            col("spotify_preview_url").cast(StringType()),
            col("spotify_id").cast(StringType()),
            col("tags").cast(StringType()),
            col("genre").cast(StringType()),
            col("year").cast(IntegerType()),
            col("duration_ms").cast(DoubleType()),
            col("danceability").cast(DoubleType())
        ).filter(col("track_id").isNotNull())

    # Bersihkan nilai default/kosong
    df_music = df_music.na.fill({
        "name": "Unknown Track",
        "artist": "Unknown Artist",
        "genre": "Unclassified",
        "year": 0,
        "duration_ms": 0.0,
        "danceability": 0.0
    })

    total_history_rows = df_history.count()
    total_music_rows = df_music.count()
    print(f"    [INFO] Baris Listening History terfilter : {total_history_rows:,} baris")
    print(f"    [INFO] Baris Music Info terfilter        : {total_music_rows:,} baris")

    # --------------------------------------------------------------------------
    # 4. OPTIMIZED BROADCAST HASH JOIN
    # --------------------------------------------------------------------------
    print("\n[*] Langkah 4: Menjalankan Optimized Broadcast Hash Join pada track_id...")
    
    # Broadcast tabel metadata musik karena ukurannya kecil (~15 MB)
    df_joined = df_history.join(
        broadcast(df_music),
        on="track_id",
        how="inner"
    )

    # Cache DataFrame joined di memori RAM klaster untuk mempercepat multi-agregasi
    df_joined.cache()
    total_joined_records = df_joined.count()
    print(f"    [SUCCESS] Join Selesai! Total baris terintegrasi: {total_joined_records:,} rekaman")

    # --------------------------------------------------------------------------
    # 5. KOMPUTASI 5 METRIK ANALITIK UTAMA
    # --------------------------------------------------------------------------
    print("\n[*] Langkah 5: Mengomputasi Agregasi Metrik Analitik...")

    # METRIK 1: Top Artis Terpopuler (Berdasarkan Total Playcount)
    print("    - Menghitung Metrik 1: Top Artis Terpopuler...")
    top_artists = df_joined.groupBy("artist") \
        .agg(
            _sum("playcount").alias("total_playcount"),
            _round(_avg("playcount"), 2).alias("avg_playcount_per_listen"),
            countDistinct("track_id").alias("unique_tracks_count")
        ) \
        .orderBy(desc("total_playcount"))

    # METRIK 2: Top Lagu / Trek Terpopuler
    print("    - Menghitung Metrik 2: Top 100 Lagu Terpopuler...")
    top_tracks = df_joined.groupBy(
            "track_id", "name", "artist", "genre", "year", 
            "spotify_preview_url", "spotify_id", "danceability"
        ) \
        .agg(
            _sum("playcount").alias("total_plays"),
            _count("user_id").alias("unique_listeners")
        ) \
        .orderBy(desc("total_plays")) \
        .limit(100)

    # METRIK 3: Statistik Performa Berdasarkan Genre
    print("    - Menghitung Metrik 3: Statistik Performa per Genre...")
    genre_analytics = df_joined.groupBy("genre") \
        .agg(
            _sum("playcount").alias("total_genre_plays"),
            _round(_avg("danceability"), 3).alias("avg_genre_danceability"),
            _round(_avg(col("duration_ms") / 60000.0), 2).alias("avg_duration_minutes"),
            countDistinct("artist").alias("total_artists")
        ) \
        .filter(col("genre") != "Unclassified") \
        .orderBy(desc("total_genre_plays"))

    # METRIK 4: Analisis Tren Musik Lintas Tahun / Dekade (Year Trends)
    print("    - Menghitung Metrik 4: Tren Konsumsi Musik Berdasarkan Tahun Rilis...")
    year_trends = df_joined.filter((col("year") >= 1950) & (col("year") <= 2025)) \
        .withColumn("decade", floor(col("year") / 10) * 10) \
        .groupBy("decade", "year") \
        .agg(
            _sum("playcount").alias("yearly_playcount"),
            _round(_avg("danceability"), 3).alias("avg_danceability"),
            countDistinct("track_id").alias("tracks_released")
        ) \
        .orderBy("year")

    # METRIK 5: Analisis Karakteristik Audio Danceability vs Popularitas
    print("    - Menghitung Metrik 5: Segmentasi Danceability...")
    danceability_metrics = df_joined.withColumn(
        "dance_category",
        when(col("danceability") < 0.4, "Low Danceability (<0.4)")
        .when((col("danceability") >= 0.4) & (col("danceability") < 0.7), "Medium Danceability (0.4-0.7)")
        .otherwise("High Danceability (>=0.7)")
    ).groupBy("dance_category") \
     .agg(
         _sum("playcount").alias("category_playcount"),
         _count("track_id").alias("total_stream_events"),
         _round(_avg(col("duration_ms") / 60000.0), 2).alias("avg_duration_min")
     ).orderBy(desc("category_playcount"))

    # --------------------------------------------------------------------------
    # 6. EKSPOR HASIL ANALISIS KE PENYIMPANAN LOKAL (COALESCE(1))
    # --------------------------------------------------------------------------
    print("\n[*] Langkah 6: Mengekspor Hasil Agregasi ke Direktori Output Lokal...")
    
    export_tasks = [
        (top_artists.limit(200), f"{LOCAL_OUTPUT_BASE}/top_artists"),
        (top_tracks,             f"{LOCAL_OUTPUT_BASE}/top_tracks"),
        (genre_analytics,        f"{LOCAL_OUTPUT_BASE}/genre_analytics"),
        (year_trends,            f"{LOCAL_OUTPUT_BASE}/year_trends"),
        (danceability_metrics,   f"{LOCAL_OUTPUT_BASE}/audio_metrics")
    ]

    for df_result, out_path in export_tasks:
        name = out_path.split("/")[-1]
        print(f"    - Menyimpan {name} ke: {out_path} ...")
        df_result.coalesce(1) \
            .write \
            .mode("overwrite") \
            .option("header", "true") \
            .csv(out_path)

    # --------------------------------------------------------------------------
    # 7. SELESAI & STATISTIK EKSEKUSI
    # --------------------------------------------------------------------------
    elapsed_time = round(time.time() - start_time, 2)
    print("\n" + "=" * 80)
    print(f"[SUCCESS] SELURUH PIPELINE BIG DATA BERHASIL DISELESAIKAN!")
    print(f"[*] Total Durasi Eksekusi : {elapsed_time} detik (~{round(elapsed_time/60, 2)} menit)")
    print(f"[*] Hasil siap divisualisasikan menggunakan Streamlit pada Fase 5.")
    print("=" * 80 + "\n")

    spark.stop()

if __name__ == "__main__":
    main()
EOF
```

Jadikan skrip tersebut memiliki izin eksekusi (*executable*):
```bash
chmod +x ~/music_bigdata_project/scripts/processing_music.py
```

---

## 4. Cara Menjalankan Skrip Pemrosesan Spark

Tersedia dua metode eksekusi di lingkungan Linux:

### Opsi A: Menjalankan Langsung via Python (Didalam venv)
Cocok untuk pengujian cepat:
```bash
# 1. Pastikan HDFS aktif
jps

# 2. Masuk ke folder proyek dan aktifkan virtual environment
cd ~/music_bigdata_project
source venv/bin/activate

# 3. Jalankan skrip
python3 scripts/processing_music.py
```

### Opsi B: Menjalankan Menggunakan `spark-submit` (Standar Industri Big Data)
Sangat direkomendasikan untuk memanfaatkan alokasi memori penuh dari klaster Spark:
```bash
cd ~/music_bigdata_project
source venv/bin/activate

spark-submit \
    --master local[*] \
    --driver-memory 4g \
    --executor-memory 4g \
    --name "Music_Analytics_Job" \
    scripts/processing_music.py
```

---

## 5. Monitoring Eksekusi via Spark Web UI

Saat program berjalan, Anda dapat memantau visualisasi DAG (*Directed Acyclic Graph*), pemanfaatan memori RAM, dan tahapan *Stage/Task* Spark melalui peramban:
* Buka peramban di alamat: [http://localhost:4040](http://localhost:4040).
* Pada tab **Jobs** dan **Stages**, Anda dapat melihat bagaimana Spark membagi $\approx 9{,}71$ juta baris menjadi beberapa partisi paralel dan mengeksekusi *Broadcast Exchange*.

---

## 6. Verifikasi Berkas Hasil Output

Setelah terminal menampilkan pesan `[SUCCESS] SELURUH PIPELINE BIG DATA BERHASIL DISELESAIKAN!`, periksa apakah berkas CSV hasil agregasi telah terbentuk di direktori lokal:

```bash
# Melihat folder hasil output
ls -la ~/music_bigdata_project/output/

# Verifikasi salah satu hasil (Top Artists)
head -n 10 ~/music_bigdata_project/output/top_artists/*.csv

# Verifikasi Top Tracks
head -n 5 ~/music_bigdata_project/output/top_tracks/*.csv
```

**Expected Result:**
Di setiap subdirektori (`top_artists`, `top_tracks`, `genre_analytics`, `year_trends`, `audio_metrics`), harus terdapat satu file berakhiran `.csv` (karena hasil operasi `coalesce(1)`) dan satu file penanda `_SUCCESS`.

---

## Ringkasan Perintah Cepat (*Cheat Sheet* Fase 3)
```bash
cd ~/music_bigdata_project
source venv/bin/activate
python3 scripts/processing_music.py
ls -la ~/music_bigdata_project/output/*/*.csv
```
Langkah selanjutnya: Lanjutkan ke **`04_Fase4_Ekspor_Output_Coalesce.md`** dan **`05_Fase5_Dashboard_Streamlit.md`** untuk membangun antarmuka web interaktif!

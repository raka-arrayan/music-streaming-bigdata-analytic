# FASE 2: SETUP LINGKUNGAN KERJA PROYEK, VIRTUAL ENVIRONMENT, DAN DEPENDENSI
## Panduan Teknis Langkah-demi-Langkah (*Hands-On Runbook*)

---

### Ringkasan Fase 2
Pada fase ini, Anda akan menyiapkan direktori kerja lokal Linux, membuat lingkungan Python terisolasi (*Virtual Environment*), dan menginstal semua paket pustaka (*dependencies*) yang dibutuhkan untuk menjalankan eksekusi Apache Spark (PySpark), manipulasi data, dan aplikasi *dashboard* interaktif Streamlit.

---

## 1. Struktur Direktori Proyek Lokal

Kita akan membuat struktur folder kerja yang rapi dan terstandarisasi di direktori *home* pengguna Linux (`~/music_bigdata_project/`):

```text
/home/ubuntu/music_bigdata_project/
│
├── venv/                       <-- Virtual environment Python
├── scripts/                    <-- Tempat skrip PySpark ETL (processing_music.py)
├── app/                        <-- Tempat skrip Dashboard Streamlit (dashboard_music.py)
├── output/                     <-- Lokasi hasil ekspor CSV analitik dari Spark
│   ├── top_artists/
│   ├── top_tracks/
│   ├── genre_analytics/
│   ├── year_trends/
│   └── audio_metrics/
├── requirements.txt            <-- Daftar pustaka dependensi Python
└── test_spark.py               <-- Skrip verifikasi inisialisasi Spark
```

Jalankan perintah berikut di terminal Linux untuk membuat seluruh folder di atas secara otomatis:

```bash
# 1. Masuk ke direktori home
cd ~

# 2. Buat folder proyek utama dan sub-folder yang dibutuhkan
mkdir -p ~/music_bigdata_project/scripts
mkdir -p ~/music_bigdata_project/app
mkdir -p ~/music_bigdata_project/output

# 3. Masuk ke dalam direktori proyek
cd ~/music_bigdata_project

# 4. Verifikasi struktur folder
tree -L 2 . || ls -la
```

---

## 2. Pemeriksaan Versi Python dan Paket Penunjang

Pastikan Linux Anda memiliki Python 3 (disarankan versi 3.8 s.d. 3.11) dan modul `venv`:

```bash
# Cek versi python
python3 --version

# Update package repository dan install python3-venv serta python3-pip
sudo apt update
sudo apt install -y python3-pip python3-venv python3-dev build-essential
```

---

## 3. Pembuatan dan Aktivasi Python Virtual Environment

Membuat lingkungan virtual terisolasi sangat penting agar pustaka proyek ini tidak bentrok dengan pustaka bawaan sistem operasi:

```bash
# Masuk ke folder proyek
cd ~/music_bigdata_project

# Membuat virtual environment bernama 'venv'
python3 -m venv venv

# Mengaktifkan virtual environment
source venv/bin/activate
```

> [!NOTE]
> Setelah diaktifkan, tanda `(venv)` akan muncul di awal baris perintah terminal Anda, menandakan bahwa setiap paket yang diinstal akan terisolasi di dalam folder ini:
> ```bash
> (venv) ubuntu@ubuntu-vm:~/music_bigdata_project$
> ```

---

## 4. Pembuatan Berkas `requirements.txt`

Buat berkas `requirements.txt` yang memuat seluruh pustaka data engineering dan visualisasi yang dibutuhkan:

```bash
cat << 'EOF' > ~/music_bigdata_project/requirements.txt
# Core Big Data Engine
pyspark==3.5.0

# Data Manipulation & Numerical Computation
pandas>=2.0.0
numpy>=1.24.0

# Visualization & Interactive Dashboard
streamlit>=1.30.0
plotly>=5.18.0
matplotlib>=3.7.0
seaborn>=0.12.0

# Utilities
pyarrow>=14.0.0
EOF
```

---

## 5. Instalasi Seluruh Dependensi

Jalankan perintah pembaruan `pip` dan instalasi pustaka dari berkas `requirements.txt`:

```bash
# Pastikan venv dalam kondisi aktif
source ~/music_bigdata_project/venv/bin/activate

# Upgrade pip ke versi terbaru
pip install --upgrade pip

# Install seluruh pustaka dependensi
pip install -r ~/music_bigdata_project/requirements.txt
```

> [!TIP]
> Proses instalasi memakan waktu 2–5 menit tergantung kecepatan internet Anda, karena pustaka `pyspark` menyertakan berkas binari JAR mesin komputasi Spark berukuran $\approx 300\text{ MB}$.

---

## 6. Verifikasi Integrasi PySpark dan JVM (Java Virtual Machine)

Untuk membuktikan bahwa PySpark dapat berkomunikasi dengan lancar dengan Java dan HDFS di sistem Anda, buat dan jalankan skrip tes sederhana:

```bash
cat << 'EOF' > ~/music_bigdata_project/test_spark.py
import sys
from pyspark.sql import SparkSession

print(f"[*] Python Version : {sys.version.split()[0]}")

try:
    print("[*] Menginisialisasi SparkSession lokal...")
    spark = SparkSession.builder \
        .appName("Test_Spark_Environment") \
        .master("local[*]") \
        .getOrCreate()
    
    print(f"[SUCCESS] Spark Version : {spark.version}")
    
    # Buat DataFrame uji coba kecil
    data = [("Apache Spark", 3.5), ("Hadoop HDFS", 3.3), ("Streamlit", 1.30)]
    df = spark.createDataFrame(data, ["Komponen", "Versi"])
    
    print("[*] Menampilkan DataFrame uji coba:")
    df.show()
    
    spark.stop()
    print("[SUCCESS] Lingkungan PySpark siap digunakan untuk pemrosesan Big Data!")

except Exception as e:
    print(f"[ERROR] Gagal menginisialisasi Spark: {e}")
    sys.exit(1)
EOF
```

Jalankan skrip verifikasi tersebut:

```bash
python3 ~/music_bigdata_project/test_spark.py
```

### Expected Output:
```text
[*] Python Version : 3.10.x
[*] Menginisialisasi SparkSession lokal...
[SUCCESS] Spark Version : 3.5.0
[*] Menampilkan DataFrame uji coba:
+------------+-----+
|    Komponen|Versi|
+------------+-----+
|Apache Spark|  3.5|
| Hadoop HDFS|  3.3|
|   Streamlit| 1.30|
+------------+-----+
[SUCCESS] Lingkungan PySpark siap digunakan untuk pemrosesan Big Data!
```

---

## 7. Panduan *Troubleshooting* Masalah Umum Fase 2

### Masalah 1: `JAVA_HOME is not set` saat Menjalankan `test_spark.py`
* **Penyebab:** Eksekutor Spark membutuhkan Java Virtual Machine (JVM), namun PySpark tidak menemukan lokasi JDK di *environment*.
* **Solusi Perbaikan:** Pastikan variabel lingkungan Java terbaca di terminal:
  ```bash
  export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
  export PATH=$PATH:$JAVA_HOME/bin
  ```
  Tambahkan juga baris tersebut ke dalam skrip aktivasi venv (`~/music_bigdata_project/venv/bin/activate`) pada baris paling akhir agar selalu otomatis diekspor saat venv diaktifkan.

### Masalah 2: `pip: error: externally-managed-environment`
* **Penyebab:** Pada Ubuntu versi terbaru (23.04 ke atas / Debian 12), instalasi pip global dibatasi.
* **Solusi:** Selalu aktifkan virtual environment terlebih dahulu (`source ~/music_bigdata_project/venv/bin/activate`), jangan install paket langsung di luar venv.

---

## Ringkasan Perintah Cepat (*Cheat Sheet* Fase 2)
Setiap kali Anda membuka terminal baru untuk bekerja pada proyek ini, jalankan perintah aktivasi berikut:

```bash
cd ~/music_bigdata_project
source venv/bin/activate
```
Langkah selanjutnya: Lanjutkan ke **`03_Fase3_ETL_dan_Processing_PySpark.md`** untuk menulis dan mengeksekusi skrip komputasi Spark!

# FASE 1: PERSIAPAN ENVIRONMENT & INGESTI DATA KE HADOOP HDFS
## Panduan Teknis Langkah-demi-Langkah (*Hands-On Runbook*)

---

### Ringkasan Fase 1
Pada fase ini, Anda akan mengunduh dataset sumber dari Kaggle, mengonfigurasi, dan mengaktifkan infrastruktur penyimpanan terdistribusi **Hadoop Distributed File System (HDFS)** pada lingkungan Linux (Ubuntu VM). Tujuannya adalah menyiapkan *Data Lake* dan mengunggah berkas mentah dataset musik (`User Listening History.csv` dan `Music Info.csv`) agar siap dibaca secara paralel oleh Apache Spark.

---

## 1. Panduan Mengunduh Dataset dari Kaggle ke Lingkungan Ubuntu

Tersedia dua metode praktis untuk mengunduh dataset [Million Song Dataset + Spotify + Last.fm](https://www.kaggle.com/datasets/undefinenull/million-song-dataset-spotify-lastfm). Anda dapat memilih salah satu metode yang paling nyaman:

### METODE A: Download Langsung dari Browser di Ubuntu (Paling Mudah)
Gunakan metode ini jika Ubuntu VM Anda memiliki antarmuka grafis desktop (*GUI*) atau peramban web:
1. Buka peramban web (seperti **Mozilla Firefox** atau **Google Chrome**) di dalam sistem operasi Ubuntu Anda.
2. Akses tautan resmi dataset Kaggle berikut:
   ```text
   https://www.kaggle.com/datasets/undefinenull/million-song-dataset-spotify-lastfm
   ```
3. Klik tombol **Download** di sudut kanan atas halaman Kaggle (masuk menggunakan akun Kaggle Anda jika diminta).
4. Berkas arsip zip bernama `million-song-dataset-spotify-lastfm.zip` (ukuran $\approx 300\text{ MB}$) akan otomatis tersimpan di folder `~/Downloads/`.
5. Buka terminal Ubuntu, buat folder penampung dataset, dan ekstrak arsip tersebut:
   ```bash
   # Buat folder penampung dataset
   mkdir -p ~/dataset

   # Pindahkan file zip yang diunduh ke folder dataset
   mv ~/Downloads/million-song-dataset-spotify-lastfm.zip ~/dataset/

   # Masuk ke folder dataset dan ekstrak berkasnya
   cd ~/dataset
   unzip million-song-dataset-spotify-lastfm.zip
   ```

---

### METODE B: Menggunakan Kaggle API di Terminal Ubuntu (Otomatis & Cepat)
Gunakan metode ini jika Anda menggunakan Ubuntu Server tanpa GUI atau menginginkan proses pengunduhan otomatis lewat *command line*:
1. Pastikan paket `python3-pip` terpasang, lalu instal CLI resmi Kaggle:
   ```bash
   pip install kaggle
   ```
2. Dapatkan kredensial API Token Kaggle:
   * Buka situs [Kaggle](https://www.kaggle.com) di peramban, masuk ke profil Anda $\rightarrow$ **Settings** $\rightarrow$ gulir ke bagian **API** $\rightarrow$ klik **Create New Token**.
   * Berkas token bernama `kaggle.json` akan otomatis terunduh ke komputer Anda.
3. Konfigurasi kredensial Kaggle di terminal Linux:
   ```bash
   # Buat folder konfigurasi tersembunyi
   mkdir -p ~/.kaggle

   # Pindahkan file kaggle.json yang baru diunduh ke folder tersebut
   mv ~/Downloads/kaggle.json ~/.kaggle/

   # Berikan hak akses terbatas untuk keamanan
   chmod 600 ~/.kaggle/kaggle.json
   ```
4. Unduh dataset secara langsung lewat terminal terminal:
   ```bash
   # Buat direktori dataset dan masuk ke dalamnya
   mkdir -p ~/dataset && cd ~/dataset

   # Download dataset menggunakan Kaggle CLI
   kaggle datasets download -d undefinenull/million-song-dataset-spotify-lastfm

   # Ekstrak file zip
   unzip million-song-dataset-spotify-lastfm.zip
   ```

---

### Verifikasi Hasil Ekstraksi Dataset di Direktori Lokal:
Jalankan perintah berikut untuk memastikan dua berkas utama telah siap:
```bash
ls -lh ~/dataset
```

**Expected Output:**
```text
-rw-r--r-- 1 ubuntu ubuntu  15M Nov 17 14:00 Music Info.csv
-rw-r--r-- 1 ubuntu ubuntu 603M Nov 17 14:00 User Listening History.csv
```

---

## 2. Pemeriksaan Variabel Lingkungan (*Environment Variables*)

Buka terminal Linux Anda, kemudian jalankan perintah berikut untuk memastikan perintah `hadoop` dan `hdfs` dapat dikenali dari direktori mana saja:

```bash
# 1. Cek variabel JAVA_HOME
echo $JAVA_HOME

# 2. Cek variabel HADOOP_HOME
echo $HADOOP_HOME

# 3. Cek versi Hadoop yang aktif
hadoop version
```

> [!TIP]
> Jika perintah di atas menghasilkan pesan *command not found*, tambahkan konfigurasi Hadoop ke file `~/.bashrc` Anda:
> ```bash
> nano ~/.bashrc
> ```
> Tambahkan konfigurasi berikut di baris paling bawah:
> ```bash
> export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64   # Sesuaikan dengan path JDK Anda
> export HADOOP_HOME=/usr/local/hadoop                 # Sesuaikan dengan path Hadoop Anda
> export HADOOP_INSTALL=$HADOOP_HOME
> export HADOOP_MAPRED_HOME=$HADOOP_HOME
> export HADOOP_COMMON_HOME=$HADOOP_HOME
> export HADOOP_HDFS_HOME=$HADOOP_HOME
> export YARN_HOME=$HADOOP_HOME
> export HADOOP_COMMON_LIB_NATIVE_DIR=$HADOOP_HOME/lib/native
> export PATH=$PATH:$HADOOP_HOME/sbin:$HADOOP_HOME/bin
> ```
> Simpan (`Ctrl + O`, `Enter`, lalu `Ctrl + X`), kemudian muat ulang konfigurasi:
> ```bash
> source ~/.bashrc
> ```

---

## 3. Format NameNode (*Hanya Saat Inisialisasi Pertama Kali*)

> [!CAUTION]
> **PENTING:** Perintah format NameNode hanya dijalankan **SATU KALI** ketika klaster Hadoop baru pertama kali dibangun. Jangan jalankan perintah ini jika HDFS Anda sudah pernah digunakan dan berisi data, karena akan menghapus seluruh metadata klaster!

Jalankan perintah berikut untuk menginisialisasi direktori penyimpanan NameNode:

```bash
hdfs namenode -format
```

**Tanda Berhasil:** Di akhir baris *output*, akan muncul pesan sukses:
```text
INFO common.Storage: Storage directory /.../dfs/name has been successfully formatted.
INFO namenode.NameNode: SHUTDOWN_MSG: Shutting down NameNode at ...
```

---

## 4. Menjalankan Layanan Daemon HDFS dan YARN

Setelah NameNode diformat, aktifkan layanan daemon HDFS (NameNode, DataNode, SecondaryNameNode) dan YARN (ResourceManager, NodeManager):

```bash
# 1. Menjalankan layanan HDFS
start-dfs.sh

# 2. Menjalankan layanan YARN (manajemen resource komputasi)
start-yarn.sh
```

---

## 5. Verifikasi Status Layanan dengan Perintah `jps`

Untuk memastikan seluruh komponen inti Big Data telah berjalan aktif di memori JVM, jalankan perintah:

```bash
jps
```

### Expected Output:
Harus muncul minimal **5 proses daemon utama Hadoop** beserta nomor PID-nya:
```text
3684 NameNode
3905 DataNode
4162 SecondaryNameNode
4407 ResourceManager
4549 NodeManager
4988 Jps
```

> [!WARNING]
> Jika **DataNode** atau **NameNode** tidak muncul dalam daftar `jps`, jangan lanjutkan ke langkah upload! Periksa bagian *Troubleshooting* di akhir dokumen ini.

---

## 6. Verifikasi Melalui Antarmuka Web (HDFS Web UI)

Buka peramban (*web browser*) di komputer Anda dan akses alamat berikut:
* **HDFS NameNode Web UI:** [http://localhost:9870](http://localhost:9870) *(Untuk Hadoop 3.x)* atau [http://localhost:50070](http://localhost:50070) *(Untuk Hadoop 2.x)*.
* **YARN ResourceManager Web UI:** [http://localhost:8088](http://localhost:8088).

Pada antarmuka web HDFS:
1. Pastikan status **Cluster Summary** menunjukkan bahwa minimal 1 DataNode dalam kondisi *Live*.
2. Buka menu tab **Utilities** -> **Browse the file system** untuk melihat struktur folder virtual HDFS.

---

## 7. Membuat Struktur Direktori Proyek di HDFS

Kita akan menyiapkan struktur direktori khusus di HDFS untuk menampung data mentah (*raw*) dan lokasi hasil analisis (*output*):

```bash
# Membuat folder root proyek di HDFS
hdfs dfs -mkdir -p /user/bigdata/music_project/raw
hdfs dfs -mkdir -p /user/bigdata/music_project/output

# Verifikasi direktori berhasil dibuat
hdfs dfs -ls /user/bigdata/music_project/
```

**Expected Output:**
```text
drwxr-xr-x   - ubuntu supergroup          0 2026-11-17 14:00 /user/bigdata/music_project/output
drwxr-xr-x   - ubuntu supergroup          0 2026-11-17 14:00 /user/bigdata/music_project/raw
```

---

## 8. Mengunggah Dataset Mentah ke HDFS (`hdfs dfs -put`)

Pindahkan/unggah kedua berkas CSV dari direktori lokal Linux (`~/dataset/`) ke dalam direktori HDFS:

```bash
# Berpindah ke folder tempat file dataset berada
cd ~/dataset/

# 1. Unggah file User Listening History (~602 MB) ke HDFS
hdfs dfs -put "User Listening History.csv" /user/bigdata/music_project/raw/

# 2. Unggah file Music Info (~15 MB) ke HDFS
hdfs dfs -put "Music Info.csv" /user/bigdata/music_project/raw/
```

> [!NOTE]
> Proses upload berkas `User Listening History.csv` membutuhkan waktu sekitar 10–30 detik tergantung kecepatan I/O disk Anda karena sistem HDFS memecah berkas $\approx 602{,}52\text{ MB}$ menjadi 5 blok terdistribusi (@ 128 MB per blok).

---

## 9. Verifikasi Keberhasilan dan Integritas Data di HDFS

Setelah proses *upload* selesai, jalankan perintah verifikasi berikut:

### A. Memeriksa Ukuran Berkas di HDFS
```bash
hdfs dfs -ls -h /user/bigdata/music_project/raw/
```

**Expected Output:**
```text
-rw-r--r--   1 ubuntu supergroup     14.99 M 2026-11-17 14:05 /user/bigdata/music_project/raw/Music Info.csv
-rw-r--r--   1 ubuntu supergroup    602.52 M 2026-11-17 14:05 /user/bigdata/music_project/raw/User Listening History.csv
```

### B. Menghitung Total Penggunaan Kapasitas HDFS
```bash
hdfs dfs -du -h /user/bigdata/music_project/raw/
```

### C. Melakukan Pratinjau (*Preview*) 5 Baris Teratas
Pastikan data tidak korup dan dapat dibaca dengan melihat baris *header* dan 5 baris pertama:

```bash
# 1. Preview isi Music Info.csv
hdfs dfs -cat /user/bigdata/music_project/raw/Music\ Info.csv | head -n 5

# 2. Preview isi User Listening History.csv
hdfs dfs -cat /user/bigdata/music_project/raw/User\ Listening\ History.csv | head -n 5
```

Jika nama kolom dan data muncul dengan format CSV yang rapi (dipisahkan koma), maka **Fase 1 telah selesai 100% dan berhasil dengan sempurna**.

---

## 10. Panduan *Troubleshooting* Masalah Umum Fase 1

### Masalah 1: `DataNode` Tidak Muncul saat Perintah `jps`
* **Penyebab:** Terjadi ketidakcocokan *Cluster ID* antara NameNode dan DataNode (biasanya terjadi jika perintah `hdfs namenode -format` dijalankan berulang kali tanpa menghapus folder data lama).
* **Solusi Perbaikan:**
  ```bash
  # 1. Matikan semua layanan Hadoop
  stop-all.sh

  # 2. Hapus direktori data sementara klaster Anda
  rm -rf /tmp/hadoop*
  rm -rf ~/hadoop_data/hdfs/datanode/*
  rm -rf ~/hadoop_data/hdfs/namenode/*

  # 3. Format ulang NameNode
  hdfs namenode -format

  # 4. Nyalakan kembali HDFS
  start-dfs.sh
  jps
  ```

### Masalah 2: Pesan Error `Name node is in safe mode` saat Upload
* **Penyebab:** HDFS baru saja aktif dan masih melakukan audit integritas blok data, sehingga sistem berada dalam mode *Read-Only* (*Safe Mode*).
* **Solusi Perbaikan:**
  Keluarkan NameNode secara manual dari *safe mode*:
  ```bash
  hdfs dfsadmin -safemode leave
  ```

### Masalah 3: Perintah `hdfs dfs -put` Gagal Karena Spasi pada Nama File
* **Penyebab:** Nama file memiliki spasi (`Music Info.csv` dan `User Listening History.csv`).
* **Solusi:** Gunakan tanda kutip ganda atau tanda *backslash*:
  ```bash
  hdfs dfs -put "Music Info.csv" /user/bigdata/music_project/raw/
  # atau
  hdfs dfs -put Music\ Info.csv /user/bigdata/music_project/raw/
  ```

---

## Ringkasan Perintah Cepat (*Cheat Sheet* Fase 1)
Jika sewaktu-waktu Anda menyalakan VM Linux kembali, cukup jalankan perintah berikut untuk mengaktifkan lingkungan HDFS:

```bash
start-dfs.sh && start-yarn.sh
jps
hdfs dfs -ls -h /user/bigdata/music_project/raw/
```
Langkah selanjutnya: Lanjutkan ke modul **Fase 2** (`02_Fase2_Setup_Project_dan_Dependencies.md`) dan modul **Fase 3** (`03_Fase3_ETL_dan_Processing_PySpark.md`)!

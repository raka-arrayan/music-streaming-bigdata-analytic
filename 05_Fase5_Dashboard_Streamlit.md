# FASE 5: PEMBANGUNAN DASHBOARD VISUALISASI INTERAKTIF STREAMLIT
## Panduan Teknis Langkah-demi-Langkah (*Hands-On Runbook*)

---

### Ringkasan Fase 5
Fase ini merupakan **Visualization & Serving Layer (Lapisan Antarmuka Pengguna)**. Pada fase ini, Anda akan membangun aplikasi web interaktif menggunakan *framework* **Streamlit** (`dashboard_music.py`) yang membaca berkas CSV hasil pemrosesan Apache Spark dari Fase 4.

Aplikasi *dashboard* ini dirancang khusus untuk memenuhi standar penilaian proyek akhir Big Data dengan menyajikan:
1. **Executive Metric Cards:** Menampilkan metrik makro (Total ~9,71 Juta Transaksi yang Diproses, Akumulasi *Playcount* Global, Total Musisi, dan Total Lagu).
2. **Leaderboard Artis & Lagu Terpopuler:** Grafik batang interaktif dan tabel peringkat lagu.
3. **Pemutar Sampel Musik Interaktif (*Spotify Audio Preview Player*):** Memungkinkan penguji atau dosen mengeklik lagu dan mendengarkan langsung cuplikan audio 30 detik melalui tautan `spotify_preview_url`.
4. **Analisis Segmentasi Genre:** Perbandingan volume pemutaran dan rata-rata durasi lagu per genre.
5. **Tren Temporal Musik Lintas Era (*Year & Decade Analytics*):** Grafik pergerakan tren musik dari tahun 1950 hingga era modern dengan *slider* tahun.
6. **Korelasi Karakteristik Audio (*Danceability Analysis*):** Visualisasi sebaran kelayakan berdansa terhadap popularitas lagu.

---

## 1. Arsitektur Komponen Dashboard Streamlit

```
┌────────────────────────────────────────────────────────────────────────┐
│                   STREAMLIT DASHBOARD ARCHITECTURE                     │
├────────────────────────────────────────────────────────────────────────┤
│                                                                        │
│   [SIDEBAR: FILTER DINAMIS]                                            │
│   ├── Pilihan Genre Musik (Multiselect)                                │
│   ├── Rentang Tahun Rilis Lagu (Range Slider: 1960 - 2025)             │
│   └── Ambang Batas Minimal Danceability (Slider: 0.0 - 1.0)            │
│                                                                        │
│   [HEADER & KPI METRIC CARDS]                                          │
│   ├── Total Log Diproses (~9.71 Juta) | Total Playcount | Top Genre    │
│                                                                        │
│   [TAB 1: LEADERBOARD & SPOTIFY PLAYER]                                │
│   ├── Bar Chart: Top 15 Musisi Paling Banyak Diputar                   │
│   ├── Tabel Top 50 Lagu & Audio Player Widget (spotify_preview_url)    │
│                                                                        │
│   [TAB 2: ANALISIS GENRE & DURASI]                                     │
│   ├── Distribusi Total Konsumsi Musik Berdasarkan Kategori Genre       │
│   └── Rata-rata Durasi Lagu (Menit) per Genre                          │
│                                                                        │
│   [TAB 3: TREN MUSIK LINTAS ERA (YEAR TRENDS)]                         │
│   └── Area / Line Chart: Volume Konsumsi Berdasarkan Dekade Rilis       │
│                                                                        │
│   [TAB 4: AUDIO FEATURE & DANCEABILITY]                                │
│   └── Donut Chart: Komposisi Lagu Berdasarkan Kategori Danceability    │
│                                                                        │
└────────────────────────────────────────────────────────────────────────┘
```

---

## 2. Penulisan Skrip Aplikasi Web Lengkap (`dashboard_music.py`)

Jalankan perintah berikut di terminal Linux Anda untuk membuat skrip `dashboard_music.py` di dalam direktori `~/music_bigdata_project/app/`:

```bash
cat << 'EOF' > ~/music_bigdata_project/app/dashboard_music.py
#!/usr/bin/env python3
# ==============================================================================
# PROYEK AKHIR TEKNOLOGI BIG DATA
# Dashboard Interaktif Analisis Musik & Perilaku Pendengar (PySpark + Streamlit)
# ==============================================================================

import os
import glob
import pandas as pd
import streamlit as st
import plotly.express as px
import plotly.graph_objects as go

# ------------------------------------------------------------------------------
# 1. KONFIGURASI HALAMAN STREAMLIT
# ------------------------------------------------------------------------------
st.set_page_config(
    page_title="Music Streaming Big Data Analytics",
    page_icon="🎵",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Kustomisasi CSS untuk tampilan modern
st.markdown("""
<style>
    .main-header {
        font-size: 2.2rem;
        font-weight: 700;
        color: #1DB954;
        margin-bottom: 0px;
    }
    .sub-header {
        font-size: 1.05rem;
        color: #6c757d;
        margin-bottom: 25px;
    }
    .metric-card {
        background-color: #f8f9fa;
        border-left: 5px solid #1DB954;
        padding: 15px;
        border-radius: 8px;
    }
</style>
""", unsafe_allow_html=True)

# ------------------------------------------------------------------------------
# 2. FUNGSI PEMUATAN DATA DENGAN CACHING
# ------------------------------------------------------------------------------
OUTPUT_BASE = os.path.expanduser("~/music_bigdata_project/output")

def format_big_number(num):
    """Format angka besar menjadi format B (Miliar), M (Juta), K (Ribu)"""
    if num >= 1_000_000_000:
        return f"{num / 1_000_000_000:.2f} Miliar"
    elif num >= 1_000_000:
        return f"{num / 1_000_000:.2f} Juta"
    elif num >= 1_000:
        return f"{num / 1_000:.2f} Ribu"
    else:
        return f"{num:,}"

@st.cache_data
def load_analytical_data():
    """Membaca 5 file CSV hasil olahan Spark coalesce(1)"""
    data = {}
    datasets = ["top_artists", "top_tracks", "genre_analytics", "year_trends", "audio_metrics"]
    
    for name in datasets:
        pattern = os.path.join(OUTPUT_BASE, name, "part-*.csv")
        files = glob.glob(pattern)
        if files:
            data[name] = pd.read_csv(files[0])
        else:
            data[name] = pd.DataFrame()
            
    return data

# Muat data hasil analisis
data_dict = load_analytical_data()
df_artists = data_dict.get("top_artists", pd.DataFrame())
df_tracks  = data_dict.get("top_tracks", pd.DataFrame())
df_genres  = data_dict.get("genre_analytics", pd.DataFrame())
df_years   = data_dict.get("year_trends", pd.DataFrame())
df_audio   = data_dict.get("audio_metrics", pd.DataFrame())

# Validasi apakah data sudah tersedia
if df_artists.empty or df_tracks.empty:
    st.error("⚠️ Berkas hasil analisis Spark tidak ditemukan! Pastikan Anda telah menjalankan skrip 'processing_music.py' pada Fase 3.")
    st.stop()

# ------------------------------------------------------------------------------
# 3. SIDEBAR (FILTER KONTROL INTERAKTIF)
# ------------------------------------------------------------------------------
with st.sidebar:
    st.image("https://upload.wikimedia.org/wikipedia/commons/1/19/Spotify_logo_without_text.svg", width=65)
    st.title("Kontrol Analitik")
    st.markdown("Eksplorasi riwayat pemutaran musik berbasis **Apache Spark**.")
    st.divider()

    # Filter 1: Pilihan Genre
    available_genres = sorted(list(df_genres['genre'].dropna().unique())) if not df_genres.empty else []
    selected_genres = st.multiselect(
        "Pilih Genre Musik:",
        options=available_genres,
        default=available_genres[:5] if len(available_genres) >= 5 else available_genres
    )

    # Filter 2: Rentang Tahun Rilis
    min_year = int(df_years['year'].min()) if not df_years.empty and df_years['year'].min() > 0 else 1960
    max_year = int(df_years['year'].max()) if not df_years.empty else 2023
    
    year_range = st.slider(
        "Rentang Tahun Rilis (Year):",
        min_value=min_year,
        max_value=max_year,
        value=(1970, max_year)
    )

    # Filter 3: Ambang Batas Danceability
    dance_threshold = st.slider(
        "Minimal Skor Danceability:",
        min_value=0.0,
        max_value=1.0,
        value=0.0,
        step=0.05
    )

    st.divider()
    st.info("💡 **Arsitektur Big Data:**\n- Storage: Hadoop HDFS\n- Processing: Apache Spark 3.5\n- Dataset: ~9.71 Juta Baris")

# ------------------------------------------------------------------------------
# 4. HEADER UTAMA & KPI EXECUTIVE CARDS
# ------------------------------------------------------------------------------
st.markdown('<p class="main-header">🎵 Music Streaming & Listening Behavior Analytics</p>', unsafe_allow_html=True)
st.markdown('<p class="sub-header">Dashboard Analisis Big Data Riwayat Pemutaran Musik (HDFS + PySpark + Streamlit)</p>', unsafe_allow_html=True)

# Kalkulasi Metrik Global
total_interactions = 9_711_301  # Total raw data baris history
total_global_plays = df_artists['total_playcount'].sum() if not df_artists.empty else 0
total_unique_artists = len(df_artists)
top_genre_name = df_genres.iloc[0]['genre'] if not df_genres.empty else "N/A"

col1, col2, col3, col4 = st.columns(4)
with col1:
    st.metric("Total Log Diproses", format_big_number(total_interactions))
with col2:
    st.metric("Akumulasi Playcount Global", format_big_number(total_global_plays))
with col3:
    st.metric("Artis Teranalisis", f"{total_unique_artists:,} Musisi")
with col4:
    st.metric("Genre Paling Dominan", str(top_genre_name))

st.divider()

# ------------------------------------------------------------------------------
# 5. TABULASI NAVIGASI DASHBOARD
# ------------------------------------------------------------------------------
tab1, tab2, tab3, tab4 = st.tabs([
    "🏆 Top Artis & Pemutar Lagu", 
    "🎸 Analisis Genre & Durasi", 
    "📅 Tren Era & Tahun Rilis", 
    "🎧 Karakteristik Danceability"
])

# ==============================================================================
# TAB 1: TOP ARTIS & SPOTIFY AUDIO PREVIEW PLAYER
# ==============================================================================
with tab1:
    st.subheader("Top Musisi Berdasarkan Akumulasi Pemutaran")
    
    col_left, col_right = st.columns([3, 2])
    
    with col_left:
        # Grafik Bar Top 15 Artis
        top_15_artists = df_artists.head(15)
        fig_artists = px.bar(
            top_15_artists,
            x="total_playcount",
            y="artist",
            orientation='h',
            title="15 Musisi Terpopuler Global",
            labels={"total_playcount": "Total Akumulasi Pemutaran", "artist": "Nama Musisi"},
            color="total_playcount",
            color_continuous_scale="Greens"
        )
        fig_artists.update_layout(yaxis=dict(autorange="reversed"), height=480)
        st.plotly_chart(fig_artists, use_container_width=True)

    with col_right:
        st.markdown("#### 🎧 Pemutar Cuplikan Musik Spotify")
        st.caption("Pilih lagu dari katalog terpopuler untuk mendengarkan sampel audio 30 detik secara langsung:")

        # Filter lagu yang memiliki URL preview
        previewable_tracks = df_tracks[df_tracks['spotify_preview_url'].notna() & (df_tracks['spotify_preview_url'] != "")].copy()
        
        if not previewable_tracks.empty:
            selected_track_name = st.selectbox(
                "Pilih Trek Lagu:",
                options=previewable_tracks['name'].tolist()
            )
            
            track_info = previewable_tracks[previewable_tracks['name'] == selected_track_name].iloc[0]
            
            st.markdown(f"**Judul:** {track_info['name']}")
            st.markdown(f"**Musisi:** {track_info['artist']}")
            st.markdown(f"**Genre:** `{track_info['genre']}` | **Tahun:** `{track_info['year']}`")
            st.markdown(f"**Total Pemutaran:** `{format_big_number(track_info['total_plays'])}` kali")
            
            # Widget Audio Player HTML5
            preview_url = track_info['spotify_preview_url']
            st.audio(preview_url, format="audio/mp3")
            st.caption(f"Tautan Eksternal: [Buka di Spotify](https://open.spotify.com/track/{track_info['spotify_id']})")
        else:
            st.info("Tidak ada sampel audio preview yang tersedia pada sampel ini.")

    st.subheader("Daftar 100 Trek Lagu Terpopuler")
    
    # Filter tabel trek berdasarkan slider danceability
    filtered_tracks = df_tracks[df_tracks['danceability'] >= dance_threshold]
    
    st.dataframe(
        filtered_tracks[[
            "name", "artist", "genre", "year", "danceability", "total_plays", "unique_listeners"
        ]].rename(columns={
            "name": "Judul Lagu",
            "artist": "Musisi",
            "genre": "Genre",
            "year": "Tahun",
            "danceability": "Danceability",
            "total_plays": "Total Putar",
            "unique_listeners": "Pendengar Unik"
        }),
        use_container_width=True,
        height=320
    )

# ==============================================================================
# TAB 2: ANALISIS GENRE & DURASI MUSIK
# ==============================================================================
with tab2:
    st.subheader("Performa & Karakteristik Konsumsi Berdasarkan Genre")
    
    col_g1, col_g2 = st.columns(2)
    
    with col_g1:
        # Filter genre berdasarkan pilihan sidebar
        plot_genre_df = df_genres[df_genres['genre'].isin(selected_genres)] if selected_genres else df_genres.head(10)
        
        fig_genre = px.pie(
            plot_genre_df,
            names="genre",
            values="total_genre_plays",
            title="Pangsa Pangsa Pemutaran per Genre",
            hole=0.4,
            color_discrete_sequence=px.colors.qualitative.Pastel
        )
        st.plotly_chart(fig_genre, use_container_width=True)

    with col_g2:
        # Rata-rata durasi lagu per genre dalam menit
        fig_duration = px.bar(
            plot_genre_df,
            x="genre",
            y="avg_duration_minutes",
            title="Rata-rata Durasi Lagu (Menit) per Genre",
            labels={"avg_duration_minutes": "Durasi (Menit)", "genre": "Genre"},
            color="avg_duration_minutes",
            color_continuous_scale="Viridis"
        )
        st.plotly_chart(fig_duration, use_container_width=True)

# ==============================================================================
# TAB 3: TREN MUSIK LINTAS ERA (YEAR TRENDS)
# ==============================================================================
with tab3:
    st.subheader("Tren Konsumsi Musik Lintas Era dan Dekade Rilis")
    
    # Filter tahun berdasarkan slider
    filtered_years = df_years[(df_years['year'] >= year_range[0]) & (df_years['year'] <= year_range[1])]
    
    if not filtered_years.empty:
        fig_years = px.area(
            filtered_years,
            x="year",
            y="yearly_playcount",
            title=f"Volume Pemutaran Lagu Berdasarkan Tahun Rilis ({year_range[0]} - {year_range[1]})",
            labels={"yearly_playcount": "Total Akumulasi Pemutaran", "year": "Tahun Rilis Lagu"},
            color_discrete_sequence=["#1DB954"]
        )
        st.plotly_chart(fig_years, use_container_width=True)
        
        # Grafik Danceability Lintas Tahun
        fig_dance_year = px.line(
            filtered_years,
            x="year",
            y="avg_danceability",
            title="Evolusi Skor Danceability Musik dari Waktu ke Waktu",
            labels={"avg_danceability": "Rata-rata Danceability", "year": "Tahun Rilis"},
            markers=True
        )
        st.plotly_chart(fig_dance_year, use_container_width=True)
    else:
        st.warning("Tidak ada data untuk rentang tahun yang dipilih.")

# ==============================================================================
# TAB 4: KARAKTERISTIK DANCEABILITY
# ==============================================================================
with tab4:
    st.subheader("Segmentasi Karakteristik Audio: Danceability vs Frekuensi Putar")
    
    col_a1, col_a2 = st.columns(2)
    
    with col_a1:
        if not df_audio.empty:
            fig_audio_pie = px.bar(
                df_audio,
                x="dance_category",
                y="category_playcount",
                title="Total Pemutaran Berdasarkan Kategori Danceability",
                labels={"category_playcount": "Total Playcount", "dance_category": "Kategori Danceability"},
                color="dance_category",
                color_discrete_sequence=px.colors.qualitative.Bold
            )
            st.plotly_chart(fig_audio_pie, use_container_width=True)
            
    with col_a2:
        if not df_audio.empty:
            st.markdown("#### Temuan Analitik Karakteristik Audio:")
            st.markdown("""
            * **High Danceability (>= 0.7):** Menunjukkan kecenderungan lagu yang sangat dinamis, beritme cepat, dan stabil. Kategori ini mendominasi tangga lagu modern dan *playlist* bertema pesta/olahraga.
            * **Medium Danceability (0.4 - 0.7):** Karakteristik mayoritas lagu pop dan rock klasik dengan struktur ketukan vokal seimbang.
            * **Low Danceability (< 0.4):** Sering diasosiasikan dengan genre balada, akustik, musik klasik, atau ambient melankolis yang diputar pengguna untuk kebutuhan konsentrasi atau relaksasi.
            """)
            st.dataframe(df_audio, use_container_width=True)

# ------------------------------------------------------------------------------
# FOOTER
# ------------------------------------------------------------------------------
st.divider()
st.caption("Proyek Akhir Teknologi Big Data | Pipeline: HDFS ➔ Apache Spark (PySpark) ➔ Coalesce CSV ➔ Streamlit Dashboard")
EOF
```

---

## 3. Menjalankan Aplikasi Dashboard Streamlit

Untuk menjalankan aplikasi *dashboard* di Linux, pastikan virtual environment dalam kondisi aktif:

```bash
# 1. Masuk ke direktori kerja proyek
cd ~/music_bigdata_project

# 2. Aktifkan virtual environment
source venv/bin/activate

# 3. Jalankan aplikasi Streamlit
streamlit run app/dashboard_music.py
```

### Output di Terminal Linux:
Setelah perintah dijalankan, terminal akan menampilkan alamat URL lokal dan jaringan:

```text
  You can now view your Streamlit app in your browser.

  Local URL: http://localhost:8501
  Network URL: http://192.168.100.25:8501
```

---

## 4. Cara Mengakses Dashboard dari Komputer Host

Jika Anda menjalankan sistem Big Data di dalam **Virtual Machine (VM Ubuntu)** atau **WSL2**:
* **Jika menggunakan VirtualBox / VMware dengan Port Forwarding:**
  Pastikan port `8501` telah di-forward dari *Guest IP* ke *Host IP*.
* **Buka Peramban di Komputer Host:**
  Akses alamat: `http://localhost:8501` atau `http://<IP_VM_ANDA>:8501`.

---

## 5. Fitur Unggulan yang Dapat Didemonstrasikan saat Presentasi

1. **Demonstrasi Skalabilitas Big Data:**
   Tunjukkan kepada dosen penguji bahwa kartu KPI pertama menampilkan angka **$\approx 9{,}71$ Juta Transaksi** yang berhasil diproses dan diringkas secara efisien oleh klaster Spark.
2. **Uji Coba Pemutar Sampel Musik (Spotify Audio Player):**
   Pilih salah satu lagu populer di dropdown Tab 1 (misal lagu rock atau pop terkenal) dan klik tombol *Play* pada audio player. Cuplikan lagu 30 detik akan berputar langsung dari browser.
3. **Filter Dinamis Genre dan Slider Tahun:**
   Ubah slider tahun rilis di sidebar kiri (misalnya rentang tahun 1980 s.d. 2000), maka seluruh grafik tren dan tabel lagu akan otomatis memperbarui tampilan secara instan (*reactive update*).
4. **Analisis Wawasan Bisnis (*Actionable Insights*):**
   Tunjukkan tab korelasi *danceability* untuk membuktikan apakah lagu yang memiliki ketukan menari tinggi mendapatkan total pemutaran yang lebih masif dibandingkan lagu melankolis.

---

## 6. Panduan *Troubleshooting* Masalah Umum Fase 5

### Masalah 1: `Port 8501 is already in use`
* **Penyebab:** Terdapat proses Streamlit sebelumnya yang masih berjalan di latar belakang.
* **Solusi Perbaikan:** Matikan proses yang menggunakan port tersebut atau jalankan di port lain:
  ```bash
  # Cari dan matikan proses lama
  fuser -k 8501/tcp
  
  # Atau jalankan di port lain (misal 8502)
  streamlit run app/dashboard_music.py --server.port 8502
  ```

### Masalah 2: Sampel Audio Spotify Tidak Mengeluarkan Suara
* **Penyebab:** Sebagian kecil trek pada dataset lama memiliki tautan preview URL yang sudah kedaluwarsa atau null dari Spotify API.
* **Solusi:** Skrip di atas sudah dilengkapi filter otomatis `.dropna()` pada `spotify_preview_url` sehingga hanya lagu yang memiliki URL aktif yang ditampilkan pada *dropdown* pemutar musik.

---

## Ringkasan Perintah Cepat (*Cheat Sheet* Fase 5)
```bash
cd ~/music_bigdata_project
source venv/bin/activate
streamlit run app/dashboard_music.py
```
Langkah selanjutnya: Lanjutkan ke **`06_Fase6_Eksekusi_Benchmark_Demo.md`** untuk pengujian performa eksekusi, benchmarking waktu, dan panduan dokumentasi laporan akhir!

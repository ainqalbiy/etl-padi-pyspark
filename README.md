# Pipeline ETL PySpark & Analisis Produksi Padi Indonesia (2020–2025)

Pipeline *End-to-End* berbasis **PySpark** dengan arsitektur **Medallion (Bronze → Silver → Gold)** untuk memproses data cuaca harian global **GHCN-Daily (`2020–2025`)** dan menggabungkannya dengan data produksi padi nasional **BPS (`2020–2024`)**, dilengkapi *benchmark* performa **Pandas vs PySpark**, eksperimen optimasi partisi/caching, visualisasi, serta pemodelan awal **PySpark MLlib**.

## Link Video
https://drive.google.com/drive/folders/18UBsK6x5fwkY069vs6xd2dZYMtaA-w3H?usp=sharing 

## Struktur Repositori

```text
etl-padi-pyspark/
├── data/
│   └── ref/
│       ├── padi_bps.csv                  # Data produksi, luas panen & produktivitas padi BPS (2020–2024)
│       └── stasiun_provinsi.csv          # Pemetaan stasiun GHCN-Daily Indonesia ke provinsi (IDM00096207 → Jambi)
├── hasil/
│   ├── benchmark.csv                     # Hasil benchmark median Pandas vs PySpark & CSV vs Parquet
│   ├── optimasi_partisi.csv              # Hasil eksperimen shuffle.partitions & cache()
│   ├── explain_csv_parquet.txt           # Perbandingan logical/physical plan CSV vs Parquet
│   ├── 01_tren_lengkap_2020_2024.png     # Grafik tren nasional produksi, luas panen & produktivitas
│   ├── 02_top10_provinsi.png             # Grafik 10 provinsi penghasil padi tertinggi
│   ├── 03_scatter_hujan_audit.png        # Grafik audit curah hujan mentah vs produktivitas
│   ├── 04_benchmark_bar.png              # Grafik perbandingan waktu eksekusi benchmark
│   ├── 04b_optimasi_partisi.png          # Grafik eksperimen shuffle.partitions & cache()
│   ├── 05_sebaran_stasiun_indonesia_rapi.png # Peta sebaran stasiun cuaca Indonesia
│   ├── bukti_oom_pandas_3thn.png         # Bukti crash RAM (OOM) Pandas pada data 3 tahun
│   └── analisis/                         # 6 file CSV output revisi dari notebook 05
├── laporan/
│   ├── laporan-etl-padi-pyspark.pdf          
├── notebooks/
│   ├── 01_ingestion_eda.ipynb            # Ingesti data mentah, EDA & pembuatan layer Bronze
│   ├── 02_etl_silver_gold.ipynb          # Pembersihan, pemetaan stasiun, agregasi & layer Silver/Gold
│   ├── 03_benchmarking.ipynb             # Benchmark Pandas vs PySpark, CSV vs Parquet & optimasi
│   ├── 04_visualisasi.ipynb              # Visualisasi hasil akhir & ekspor laporan
│   └── 05_analisis_sql_ml.ipynb          # Audit koreksi revisi/gold, Spark SQL YoY & regresi MLlib
├── .gitignore
├── requirements.txt
└── README.md
```

> Folder data berukuran besar (`raw/`, `bronze/`, `silver/`, `gold/`, `stations.txt`, dan file `.parquet`/`.zip`) tidak diunggah ke GitHub dan disimpan di Google Drive.

## Anggota Tim & Pembagian Branch

| Anggota | NIM | Branch | Kontribusi Utama |
| :--- | :---: | :--- | :--- |
| **Nurul A'inun Qalbiy. H** | `241011027` | `main` | Visualisasi (`04`), analisis lanjutan & MLlib (`05`), integrasi repo & `README.md` |
| **Hera Andira** | `241011009` | `benchmark` *(cek nama branch di repo)* | Benchmarking & optimasi (`03`), file `benchmark.csv`, `optimasi_partisi.csv`, `explain`, grafik & bukti OOM |
| **Aprilianti Saputri** | `241011005` | `etl-silver-gold` | Transformasi & pembersihan layer Silver–Gold (`02`) |
| **Zahra Firdauzi** | `241011040` | `ingestion` | Ingesti data mentah & EDA awal (`01`) |

## Ringkasan Hasil Utama

### 1. Benchmark Performa (`hasil/benchmark.csv`)

| Skenario | Cakupan Data | Waktu Median | Keterangan |
| :--- | :--- | :---: | :--- |
| Pandas, CSV | 1 tahun (`2020`) | `32,66` dtk | `1,19×` lebih cepat dari PySpark karena tanpa *overhead* JVM |
| PySpark, CSV | 1 tahun (`2020`) | `38,73` dtk | Basis perbandingan skala |
| PySpark, CSV | 3 tahun (`2020–2022`) | `113,90` dtk | `2,94×` waktu 1 tahun (hampir linier); **Pandas mengalami OOM** |
| PySpark, CSV | 6 tahun (`2020–2025`) | `238,81` dtk | `6,17×` waktu 1 tahun — tetap stabil di lingkungan Colab |
| PySpark PRCP, CSV | 6 tahun (`2020–2025`) | `237,88` dtk | Pemindaian penuh teks CSV mentah |
| PySpark PRCP, Parquet | 6 tahun (`2020–2025`) | **`27,05` dtk** | **`8,79×` lebih cepat** dibanding CSV pada kueri yang sama |

### 2. Optimasi `shuffle.partitions` & `cache()` (`hasil/optimasi_partisi.csv`)

| `shuffle_partitions` | Mode | Waktu Median |
| :---: | :--- | :---: |
| `8` | `tanpa_cache` | `27,02` dtk |
| `16` | `tanpa_cache` | `26,51` dtk |
| `64` | `tanpa_cache` | **`26,27` dtk** |
| `200` | `tanpa_cache` | `26,76` dtk |
| `16` | `dengan_cache` | `32,92` dtk |

* Variasi partisi `8–200` hanya berselisih `0,75` dtk karena kueri `PRCP` Indonesia sangat selektif sehingga *bottleneck* berada pada pemindaian/filter data, bukan *shuffle*.
* Penggunaan `cache()` justru `6,41` dtk (`24,2%`) lebih lambat dari `tanpa_cache` di partisi `16` akibat beban memori JVM pada kueri sekali jalan (*single-pass*) di mesin bermemori terbatas.

### 3. Tren Nasional Padi & Cuaca (`2020–2024`, dari `revisi/gold`)

| Tahun | Luas Panen (ha) | Produksi (ton) | Produktivitas (ku/ha) | Rata Suhu (°C) | Rata Hujan Mentah (mm) |
| :---: | :---: | :---: | :---: | :---: | :---: |
| `2020` | `10.657.274,96` | `54.649.202,24` | `51,28` | `27,43` | `16,59` |
| `2021` | `10.411.801,22` | `54.415.294,22` | `52,26` | `27,23` | `16,98` |
| `2022` | `10.452.672,35` | `54.748.975,85` | `52,38` | `27,13` | `15,05` |
| `2023` | `10.213.705,17` | `53.980.993,19` | `52,85` | `27,54` | `13,05` |
| `2024` | `10.046.135,48` | `53.142.726,94` | `52,90` | `27,78` | `14,74` |

* Dari `2020` ke `2024`, luas panen menyusut **`-5,73%`** dan produksi turun **`-2,76%`**, sementara produktivitas nasional naik **`+3,16%`**.
* **Top 5 produsen padi rata-rata (`2020–2024`):** Jawa Timur (`9,6483` jt ton), Jawa Tengah (`9,2879`), Jawa Barat (`9,0662`), Sulawesi Selatan (`4,9708`), dan Sumatera Selatan (`2,7626`).
* **Perubahan produksi YoY `2022 → 2023` paling ekstrem:** penurunan terdalam di **Kepulauan Riau (`-36,08%`)** dan kenaikan tertinggi di **DKI Jakarta (`+14,39%`)**, umumnya dipicu perubahan luas panen.

### 4. Korelasi & Evaluasi MLlib `2024` (`revisi/gold`)

* Dataset `revisi/gold` memuat **`170` baris** (`34` provinsi × `5` tahun), dengan `suhu_rata` valid `≥180` hari sebanyak **`161`**, `hujan_harian` valid `≥180` hari **`0`**, dan `hujan_harian_mentah` sebanyak **`161`**.
* **Korelasi terhadap `produktivitas_ku_ha`:** `hujan_harian` (`n = 0`, `r = None`), `suhu_rata` (`n = 161`, `r = 0,0013`), dan `hujan_harian_mentah` khusus audit (`n = 161`, `r = -0,0808`).
* **Regresi Linear PySpark MLlib** (latih `2020–2023`, `n = 129`; uji `2024`, `n = 32`):
  * **Model Suhu Valid (`suhu_rata`, `≥180` hari):** `RMSE = 8,5013 ku/ha` (baseline rata-rata latih: `8,5012 ku/ha`), `MAE = 7,0748 ku/ha`, `R² = -0,005397`.
  * **Model Audit (`suhu_rata`, `hujan_harian_mentah`):** `RMSE = 8,5349 ku/ha`, `MAE = 7,1393 ku/ha`, `R² = -0,013360`.
  * Nilai `R²` negatif menegaskan bahwa agregat cuaca tahunan tingkat provinsi saja tidak cukup memprediksi produktivitas padi tanpa fitur lain (irigasi, pupuk, varietas benih, hama, dan sebaran cuaca musiman).

## Catatan Kualitas Data & Koreksi ETL

## Visualisasi

![Tren Nasional 2020–2024](hasil/01_tren_lengkap_2020_2024.png)
![Top 10 Provinsi Penghasil Padi](hasil/02_top10_provinsi.png)
![Benchmark Pandas vs PySpark](hasil/04_benchmark_bar.png)
![Optimasi Shuffle Partitions & Cache](hasil/04b_optimasi_partisi.png)

## Cara Menjalankan Ulang

1. Siapkan folder `MyDrive/etl-padi-data/` di Google Drive dan unggah file referensi dari `data/ref/`.
2. Jalankan notebook secara berurutan di Google Colab: `01_ingestion_eda.ipynb` → `02_etl_silver_gold.ipynb` → `03_benchmarking.ipynb` → `04_visualisasi.ipynb` → `05_analisis_sql_ml.ipynb`.
3. Pastikan dependensi pada `requirements.txt` terpasang (Java/JDK juga dibutuhkan jika dijalankan di luar Colab).

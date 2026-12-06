# Uji Beban Web (Grafana k6 + GitHub Actions)

Aplikasi untuk menguji seberapa kuat sebuah website menahan banyak pengunjung sekaligus (*load test*). Semuanya berjalan **gratis di GitHub Actions**, tanpa perlu server sendiri. Kamu membukanya lewat browser dari alamat `https://xxxx.trycloudflare.com`, mengisi alamat situs yang mau diuji, lalu mengunduh laporannya.

## Penting dibaca dulu

- **Hanya uji situs milikmu sendiri** atau situs yang kamu punya izin tertulis untuk mengujinya. Menguji situs orang lain tanpa izin bisa dianggap serangan dan melanggar hukum.
- Alamat `trycloudflare.com` **berubah setiap kali** workflow dijalankan, dan aplikasi **tidak hidup selamanya** (maksimal sekitar 5 jam 20 menit, atau mati otomatis jika didiamkan 15 menit).
- Hasil tes berasal dari satu mesin GitHub. Angkanya menggambarkan kondisi dari mesin itu, bukan kapasitas maksimum server yang sebenarnya.

## Isi repo

| File | Fungsi |
|---|---|
| `app.py` | Aplikasi web (halaman yang kamu buka di browser) |
| `script.js` | Skenario tes Grafana k6 |
| `requirements.txt` | Daftar library Python yang dipasang otomatis |
| `.github/workflows/loadtest.yml` | Resep GitHub Actions yang menjalankan semuanya |

## Langkah 1: Siapkan repo (sekali saja)

1. Masuk ke [github.com](https://github.com) (daftar dulu kalau belum punya akun).
2. Klik **New repository**, beri nama bebas (misalnya `uji-beban`), pilih **Public**, lalu **Create repository**.
3. Di halaman repo, klik **Add file → Upload files**, lalu unggah `app.py`, `script.js`, `requirements.txt`, dan `README.md`. Klik **Commit changes**.
4. File workflow dibuat dengan cara lain, karena folder tersembunyi sering gagal diunggah:
   - Klik **Add file → Create new file**.
   - Pada kolom nama, ketik persis: `.github/workflows/loadtest.yml` (tanda `/` otomatis membuat folder).
   - Salin seluruh isi file `loadtest.yml` ke kolom isi, lalu klik **Commit changes**.

> Jika kamu sebelumnya memakai Locust: hapus `locustfile.py` dari repo, lalu ganti `app.py`, `requirements.txt`, dan `loadtest.yml` dengan versi terbaru.

## Langkah 2: Isi kunci rahasia (Secrets)

Buka repo → **Settings → Secrets and variables → Actions → New repository secret**. Tambahkan satu per satu:

| Nama (harus persis) | Isi | Wajib? |
|---|---|---|
| `APP_PASSWORD` | Kata sandi buatanmu untuk membuka aplikasi | **Sangat disarankan.** Tanpa ini, siapa pun yang tahu alamatnya bisa memakai aplikasimu |
| `GEMINI_API_KEY` | API key Gemini dari [aistudio.google.com/apikey](https://aistudio.google.com/apikey) | Opsional. Tanpa ini laporan tetap jadi, tetapi tanpa narasi AI |
| `NTFY_TOPIC` | Nama acak yang sulit ditebak, misalnya `uji-beban-k39xa7` | Opsional. Alamat dikirim ke HP lewat aplikasi [ntfy](https://ntfy.sh), jadi tidak perlu membuka GitHub |

## Langkah 3: Jalankan

1. Buka tab **Actions** di repo. Jika muncul tombol untuk mengaktifkan workflow, klik tombol itu.
2. Pilih **Uji Beban (k6)** di daftar kiri, klik **Run workflow**, lalu klik tombol hijau **Run workflow**.
3. Tunggu sekitar 1 menit, lalu klik run yang baru muncul (lingkaran kuning berputar).
4. Alamat `https://....trycloudflare.com` tampil di bagian **Annotations** atau **Summary** pada halaman run itu. Klik alamatnya.
5. Jika halaman belum terbuka, tunggu 10–30 detik lalu segarkan. Alamat baru butuh waktu untuk aktif.

## Langkah 4: Pakai aplikasinya

1. Masukkan kata sandi (jika kamu mengisi `APP_PASSWORD`).
2. Isi **Alamat situs yang diuji**, misalnya `contoh.com`.
3. Centang pernyataan bahwa kamu punya izin menguji situs itu.
4. Klik **Mulai uji**. Grafik langsung bergerak selama tes berjalan.
5. Setelah selesai, klik **Unduh laporan (.html)**. Buka file itu dengan browser mana saja. Tombol **Unduh data mentah (.zip)** berisi file CSV untuk analisis lanjutan.

Kalau hanya mengisi alamat situs, tes sudah bisa jalan dengan nilai bawaan. Buka **Pengaturan lanjutan** jika ingin mengubahnya:

| Pengaturan | Artinya | Bawaan |
|---|---|---|
| Jumlah user | Pengunjung virtual yang aktif bersamaan | 50 |
| User baru per detik | Kecepatan menambah pengunjung | 5 |
| Durasi | Lama tes (detik) | 120 |
| Path | Halaman yang dikunjungi, satu per baris (`/`, `/produk`, dst.) | `/` |
| Jeda min/maks | Waktu "membaca" antar klik tiap pengunjung | 1–3 detik |
| Berhenti jika gagal ≥ | Hentikan tes otomatis bila persentase gagal melewati angka ini (0 = tidak aktif) | 0 |
| Spesifikasi server | Isi bila tahu, misalnya `2 vCPU, 4 GB RAM, Nginx + PHP-FPM + MySQL`. Rekomendasi jadi lebih konkret | kosong |

Saran untuk pemula: mulai dari 50 user selama 2 menit, lalu naikkan bertahap (100, 200, 500) sampai situs mulai melambat. Titik itulah batas situsmu.

## Cara membaca laporan

- **Sehat / Perlu perhatian / Kritis**: penilaian umum berdasarkan persentase gagal dan kecepatan respons.
- **p95**: 95% pengunjung mendapat respons lebih cepat dari angka ini. Idealnya di bawah 1000 ms.
- **Gagal**: persentase request yang error. Idealnya di bawah 1%.
- **RPS**: jumlah request per detik yang mampu dilayani.
- **Analisis**: saran perangkat keras (misalnya tambah RAM atau vCPU) dan perangkat lunak (misalnya aktifkan cache dan gzip di web server).
- Bagian **Generator beban** menunjukkan beban mesin penguji. Jika CPU-nya mendekati 100%, hasil tes terbatasi mesin penguji, bukan server targetmu.

## Mematikan aplikasi

Klik **Matikan server** di pojok kanan atas aplikasi. Kalau didiamkan, aplikasi mati sendiri setelah 15 menit tanpa aktivitas. Kamu juga bisa membatalkan lewat tab Actions: buka run-nya, lalu klik **Cancel workflow**.

Hasil tes juga tersimpan di bagian **Artifacts** halaman run (selama 7 hari), sebagai cadangan jika sempat lupa mengunduh.

## Masalah umum

| Masalah | Penyebab dan solusi |
|---|---|
| Alamat tidak terbuka | Tunggu 30 detik lalu segarkan. Jika masih gagal, jalankan ulang workflow |
| Run gagal di tahap tunnel | Layanan Cloudflare gratis sesekali sibuk. Jalankan ulang workflow |
| "Host tidak ditemukan" | Alamat salah ketik atau situs belum aktif |
| "Alamat IP privat/lokal tidak diizinkan" | Aplikasi tidak bisa menguji alamat internal (misalnya `192.168.x.x`). Pakai alamat publik |
| Banyak error 429 | Situs target memakai pembatas trafik (rate limit/WAF). Izinkan IP penguji sementara |
| Laporan tanpa narasi AI | `GEMINI_API_KEY` belum diisi atau salah. Temuan otomatis tetap ada di laporan |
| Muncul "k6 belum terpasang" | Langkah "Pasang k6" di workflow gagal atau terhapus. Pastikan `loadtest.yml` versi terbaru |
| Aplikasi mati sendiri | Normal: tidak ada aktivitas selama 15 menit, atau batas waktu job tercapai. Jalankan workflow lagi |
| Lupa kata sandi | Ubah secret `APP_PASSWORD`, lalu jalankan ulang workflow |

## Batas dan etika pemakaian

- Maksimal 2000 user dan 30 menit per tes.
- Repo publik tidak dibatasi menit Actions, tetapi GitHub punya aturan pemakaian wajar. Jalankan seperlunya, jangan membiarkannya menyala terus.
- Jangan membagikan alamat trycloudflare atau kata sandimu kepada orang yang tidak kamu percaya.

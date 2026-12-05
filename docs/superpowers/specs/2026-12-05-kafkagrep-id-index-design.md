# Desain: index ID di kafkagrep, scan lebih cepat, command pendek, UI baru

Tanggal: 2026-12-05. Status: menunggu persetujuan.

## Tujuan

Mencari pesan berdasarkan ID di dalam value pada topic 50 GB+ masih terlalu lama, command-nya
panjang, dan UI-nya kurang enak dipakai.

## Sasaran

- Cari ID di topic yang sudah ter-index selesai di bawah 1 detik (target, belum diukur).
- Pemakaian harian cukup `kg <topic> <id>`.
- Scan (teks bebas, topic tanpa index) memakai semua core dan menampilkan yang terbaru dulu.
- UI menampilkan hasil, detail, progress, dan status index dengan jelas.

## Bukan sasaran

- Full-text index atas isi pesan, query SQL, agregasi.
- Decode Avro atau Protobuf. Value harus JSON agar bisa di-index.
- TLS/SASL, auth, multi-user.

## Anti-sasaran

- Hasil "tidak ketemu" atau hasil terpotong yang diam-diam salah.
- Commit offset atau join consumer group. kafkagrep tetap tidak terlihat sebagai consumer.

## Batasan

- Kafka tidak punya filter di broker. Backfill pertama harus membaca seluruh topic sekali
  (secara teori sekitar 7 menit untuk 50 GB di 1 Gbps).
- Tetap satu binary Go, aset UI di-embed, tanpa CDN.

## Pendekatan

| Pendekatan | Trade-off |
|---|---|
| Scan cepat saja | Tanpa komponen baru, tapi ID lama atau yang tidak ada tetap membaca semuanya |
| **Index di dalam kafkagrep (dipilih)** | Lookup cepat; butuh proses yang selalu jalan dan satu kali backfill |
| ClickHouse | Query lebih kaya, tapi ada infra baru |

Dipilih user: index di dalam kafkagrep. Scan cepat ikut dibangun sebagai cadangan.

## Command

```text
kg serve                    # web UI + indexer, satu proses
kg news-raw 3f9c2a1b        # lookup ID
kg news-raw timeout -t      # paksa scan teks
kg news-raw timeout -t -s 6h -n 20
kg status                   # progress dan ukuran index
```

- Nama binary menjadi `kg`. Flag gaya lama dihapus.
- Output tabel ringkas di terminal, NDJSON otomatis jika di-pipe.
- `-n` default 1 untuk lookup ID, 50 untuk scan.
- Flag boleh ditulis sebelum atau sesudah argumen.
- Argumen kedua dianggap ID kecuali ada `-t`. Topic tanpa index memakai field `id`, bisa diganti
  dengan `-f data.id`.
- Argumen topic menerima daftar dipisah koma atau `/regex/`.
- `-s` (since), `--from-offset`, dan `-i` (abaikan huruf besar kecil) tetap ada. `-mode` dihapus
  karena scan selalu dari yang terbaru atas seluruh rentang.
- Query `-t` mendukung bentuk yang sudah ada: substring, `/regex/`, `value.x == "y"`.

Config `~/.config/kg/config.json`, bisa ditimpa env `KG_BROKERS` dan `KG_SERVER`:

```json
{
  "brokers": ["localhost:9092"],
  "server": "http://127.0.0.1:8080",
  "listen": "127.0.0.1:8080",
  "data_dir": "~/.local/share/kg",
  "index": [{ "topic": "news-raw", "field": "id" }]
}
```

## Arsitektur

`kg serve` adalah satu-satunya proses yang membuka file index. CLI bertanya lewat HTTP.
Jika server tidak terjangkau, CLI memberi tahu di stderr lalu scan langsung ke broker.

| Paket | Tugas |
|---|---|
| `internal/scan` | Engine scan |
| `internal/index` | Penyimpanan index dan indexer |
| `internal/server` | HTTP API, SSE, UI |
| `internal/config` | Config dan env |
| `cmd/kg` | Parsing argumen dan output |

### Index

- Penyimpanan: bbolt (embedded, pure Go).
- Per topic: key `id | partition | offset`, value timestamp. Satu ID boleh muncul berkali-kali;
  hasil diurutkan dari yang terbaru.
- Offset berikutnya per partition disimpan dalam transaksi yang sama dengan entry, sehingga
  restart aman dan melanjutkan dari posisi terakhir.
- Indexer mulai dari offset paling awal lalu terus mengikuti pesan baru. Partition baru ikut diambil.
- Field ID memakai path bertitik (`id`, `data.article.id`). String dan angka diterima; angka besar
  tidak boleh kehilangan presisi. Pesan non-JSON atau tanpa field dihitung sebagai "dilewati" dan
  tampil di status.
- Retention: tiap jam, entry di bawah log start offset dihapus.
- Topic dibuat ulang (topic ID berubah): index topic itu dibuang dan dibangun lagi.
- Field di config berubah: index topic itu dibangun lagi.
- Perkiraan ukuran: sekitar 150 MB untuk 1,7 juta record (50 GB dengan record 30 KB). Belum diukur.

### Alur lookup

1. Cari ID di index, ambil record tepat di partition dan offset tersebut.
2. Record sudah hilang (retention atau compaction, offset yang kembali berbeda): abaikan entry itu.
3. Tidak ketemu: scan hanya rentang yang belum ter-index (`offset berikutnya` sampai akhir),
   dengan pencocokan field yang sama persis.
4. Ketemu di index dan lag kecil: rentang yang belum ter-index tetap dicek dulu supaya versi
   terbaru yang menang. Saat backfill masih jauh, hasil index langsung dikembalikan dengan catatan
   bahwa mungkin ada versi lebih baru.
5. Hasil selalu menyebut sumbernya (index atau scan) dan rentang yang sudah dicek.
6. Topic tanpa index: scan penuh dari yang terbaru, disertai saran menambahkannya ke config.

### Scan

- Partition dibagi ke beberapa client; decode dan filter jalan di worker sebanyak jumlah core.
- Urutan terbaru dulu: rentang dibaca per potongan mundur, berhenti saat limit tercapai. Urutan
  antar partition mengikuti potongan, lalu hasil diurutkan menurut timestamp; bukan jaminan urutan
  global yang ketat.
- Default membaca seluruh rentang yang diminta (tidak ada batas diam-diam per partition).
- Kurangi alokasi: map header hanya dibuat saat cocok, progress memakai atomic,
  case-insensitive tanpa menyalin value.
- Perbaiki: error fetch (termasuk EOF) tidak boleh mengakhiri scan sebagai sukses; scan harus
  selesai pada topic compacted atau transactional walau offset terakhir tidak pernah muncul.
- Ukuran fetch hanya diubah jika benchmark membuktikan lebih cepat.

### HTTP API

- `GET /api/search` (SSE, sudah ada): ditambah kecepatan, byte terbaca, dan sumber hasil.
- `GET /api/lookup?topic=&id=`: hasil lookup.
- `GET /api/topics`: daftar topic beserta status index.

### UI

```text
 kg                                          index: news-raw 100% · lag 12
 [topic ▾] [ ID atau teks .................. ] [ID|Teks] [1h 6h 1d all] [Cari]
 38% · 19 / 50 GB · 210 MB/s · sisa 2m30s                           [Stop]
 ┌ hasil, terbaru di atas ───────────┬ detail ───────────────────────────┐
 │ 12:03:11  p5 · 2500043  3f9c2a…   │ JSON + highlight field · Copy     │
 │ 11:58:02  p1 · 1200981  3f9c2a…   │ key, headers, timestamp           │
 └───────────────────────────────────┴───────────────────────────────────┘
```

- Gelap dan terang mengikuti sistem. Di layar sempit, detail pindah ke bawah baris.
- Autocomplete topic. Mode otomatis ID untuk topic ter-index.
- Keyboard: `/` fokus, `Enter` cari, `Esc` stop, panah pindah hasil.
- URL menyimpan pencarian agar bisa dibagikan.
- HTML, CSS, dan JS dipindah dari string Go ke file di `web/`, tanpa framework dan build step.

## Operasional

- Default listen hanya `127.0.0.1` karena tidak ada auth. Akses dari laptop ke server memakai
  SSH tunnel.
- Docker dan compose diperbarui dengan volume untuk `data_dir`.
- Indexer sebaiknya jalan dekat broker.

## Pengujian

- Unit test dan integrasi dengan broker palsu `kfake` dari franz-go.
- Kasus wajib: restart di tengah backfill, retention, topic dibuat ulang, compacted dan
  transactional, error fetch, ID di rentang yang belum ter-index.
- Benchmark sebelum dan sesudah pada data seed (seed ditambah field `id` dan ukuran record).

## Urutan pengerjaan

1. Engine scan: perbaikan bug dan paralel.
2. Config dan command `kg`.
3. Index, indexer, lookup.
4. UI baru.
5. Docker, README, benchmark.

## Diserahkan ke pembuat

Ukuran potongan scan mundur, jumlah client per broker, ukuran batch transaksi, detail visual UI.

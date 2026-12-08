# End-to-End Distributed Tracing pada Pipeline Komunikasi Asinkron

Implementasi lengkap *manual W3C TraceContext propagation* (`traceparent`) menggunakan **OpenTelemetry**, **RabbitMQ (dengan Dead Letter Queue)**, dan **Jaeger UI**.

## Struktur Proyek
- `docker-compose.yml` — Infrastruktur Jaeger All-in-One (`:16686`, `:4317`, `:4318`) & RabbitMQ Management (`:5672`, `:15672`).
- `order_service.py` — Producer / HTTP Entry Point (`POST /orders`, `GET /health`), Root Span (`SERVER`), Producer Span (`PRODUCER`), W3C `inject`, validasi input & autentikasi `X-API-Key`.
- `notification_service.py` — Consumer / Worker, W3C `extract`, Child Span (`CONSUMER`), structured JSON logging (`trace_id`, `span_id`), exception handling (`StatusCode.ERROR`) & routing ke Dead Letter Queue (`order_notifications_dlq`).
- `test_tracing.py` — Skrip verifikasi otomatis (TC-01 Happy Path, TC-02 Auth & Validasi, TC-03 Error & DLQ, TC-04 Tail Latency P95/P99 & Queueing Delay).
- `docs/SRS.md` & `docs/architecture.svg` — Spesifikasi kebutuhan (IEEE 830), diagram arsitektur interaktif, sequence diagram, dan flowchart.
- `.env.example` & `.env` — Manajemen konfigurasi & kredensial berbasis environment variables.

---

## Langkah Menjalankan & Verifikasi (Windows PowerShell)

### 1. Jalankan Infrastruktur Docker (Jaeger & RabbitMQ)
Pastikan **Docker Desktop** sudah menyala, lalu jalankan:
```powershell
docker compose up -d
docker compose ps
```
> **Catatan:** Jika sebelumnya RabbitMQ sudah pernah memiliki queue `order_notifications` lama tanpa konfigurasi DLX, jalankan `docker compose down -v; docker compose up -d` sekali agar topologi DLX/DLQ terbentuk bersih.

### 2. Jalankan Consumer (`notification_service.py`) di Terminal 1
> **Catatan Python Environment:** Seluruh paket yang dibutuhkan (`flask`, `pika`, `opentelemetry-*`, `python-dotenv`, `requests`) sudah terpasang di Python global (`python`). Jika ingin memakai `.venv`, jalankan `.\.venv\Scripts\python.exe -m pip install -r requirements.txt` saat tersambung ke internet.

```powershell
python notification_service.py
```

### 3. Jalankan Producer (`order_service.py`) di Terminal 2
```powershell
python order_service.py
```

### 4. Kirim HTTP Request Pengujian di Terminal 3

#### A. Pengujian Manual (Single Request — Happy Path)
Ambil nilai `ORDER_API_KEY` dari file `.env`, lalu jalankan:
```powershell
$apiKey = (Get-Content .env | Where-Object { $_ -match '^ORDER_API_KEY=' }) -replace '^ORDER_API_KEY=', ''

curl.exe -X POST http://localhost:5000/orders `
  -H "Content-Type: application/json" `
  -H "X-API-Key: $apiKey" `
  -d "{\"order_id\": \"ORD-1001\", \"item\": \"Buku Diktat Scalable\", \"amount\": 150000}"
```

#### B. Pengujian Manual Skenario Error -> Dead Letter Queue (DLQ)
```powershell
curl.exe -X POST http://localhost:5000/orders `
  -H "Content-Type: application/json" `
  -H "X-API-Key: $apiKey" `
  -d "{\"order_id\": \"ORD-ERR-01\", \"item\": \"Simulasi Error\", \"amount\": 50000, \"simulate_error\": true}"
```

#### C. Pengujian Otomatis Lengkap (TC-01 s.d. TC-04 + Hitung P95/P99 & Queueing Delay)
```powershell
python test_tracing.py
```

#### D. Unit Test Lokal (Tanpa Docker)
```powershell
python -m pytest -v tests/test_unit_tracing.py
```

---

## Checklist Verifikasi (Sesuai PDF Bagian 3.4)

1. **Jaeger UI (`http://localhost:16686`):**
   - Pilih **Service:** `order-service` -> klik **Find Traces**.
   - Buka salah satu trace `ORD-1001` dan verifikasi **3 Span dalam 1 Trace ID yang sama**:
     - Span 1 (Root Span): `POST /orders` (`span.kind=server`, Service: `order-service`)
     - Span 2 (Child Span Producer): `publish_order_created` (`span.kind=producer`, Service: `order-service`)
     - Span 3 (Child Span Consumer): `process_notification` (`span.kind=consumer`, Service: `notification-service`)
   - Buka trace `ORD-ERR-01` dan pastikan span `process_notification` memiliki tanda **Error** (`otel.status_code=ERROR`) beserta log exception stacktrace.
2. **Evaluasi Queueing Delay & Tail Latency (P95/P99):**
   - Di tampilan timeline Jaeger UI untuk trace batch (`ORD-BATCH-*`), amati jeda waktu antara berakhirnya `publish_order_created` dan dimulainya `process_notification` (**queueing delay**) dibanding durasi aktual `process_notification` (**processing duration**).
   - Bandingkan juga dengan ringkasan P50/P95/P99 yang dicetak oleh `test_tracing.py`.
3. **Korelasi Structured JSON Log:**
   - Cocokkan nilai `"trace_id"` pada output JSON di terminal `notification_service.py` dengan **Trace ID** di Jaeger UI — keduanya harus **persis sama** (32 karakter heksadesimal).
4. **RabbitMQ Management Dashboard (`http://localhost:15672`):**
   - Login dengan kredensial di `.env` (`guest` / `guest`).
   - Buka tab **Queues and Streams** dan pastikan queue `order_notifications_dlq` berisi pesan gagal dari pengujian `ORD-ERR-01`.

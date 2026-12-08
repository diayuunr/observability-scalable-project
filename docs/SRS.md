# Software Requirements Specification (SRS)
## Implementasi End-to-End Distributed Tracing pada Pipeline Komunikasi Asinkron (Message Broker)

**Standar Acuan:** IEEE 830, IEEE 829, ISO/IEC 25010, W3C TraceContext Specification  
**Versi:** 1.0  
**Tanggal:** 2026-12-08  
**Status:** Menunggu Konfirmasi User sebelum Implementasi

---

## 1. Pendahuluan

### 1.1 Tujuan
Dokumen ini mendefinisikan kebutuhan fungsional, non-fungsional, arsitektur, dan rencana verifikasi untuk menyelesaikan penugasan **End-to-End Distributed Tracing pada Pipeline Komunikasi Asinkron (RabbitMQ + OpenTelemetry + Jaeger)** sesuai spesifikasi PDF tugas mandiri serta standar kualitas & keamanan (*Security by Design*).

### 1.2 Ruang Lingkup Sistem
Sistem terdiri dari 3 komponen utama ditambah backend observability:
1. **Order Service (Producer / HTTP Entry Point)** — Layanan Flask (`port 5000`) yang menerima `POST /orders`, membuat Root Span (`SERVER`) dan Producer Span (`PRODUCER`), melakukan manual `inject` W3C `traceparent` ke AMQP headers, lalu mempublikasikan event ke RabbitMQ.
2. **Message Broker (RabbitMQ)** — Meneruskan pesan pada queue `order_notifications` dengan mempertahankan AMQP headers tanpa modifikasi, serta mendukung routing pesan gagal ke Dead Letter Queue (`order_notifications_dlq`).
3. **Notification Service (Consumer / Worker)** — Mengonsumsi pesan dari `order_notifications`, melakukan manual `extract` W3C `traceparent`, membuat Child Span (`CONSUMER`) yang terhubung ke parent context, mencetak *structured JSON log* berisi `trace_id` & `span_id`, dan menangani exception dengan `StatusCode.ERROR` + routing ke DLQ.
4. **Jaeger All-in-One** — Menerima span melalui OTLP gRPC (`:4317`) dan menampilkan visualisasi trace & latency melalui Jaeger Web UI (`http://localhost:16686`).

---

## 2. Hasil Audit Pekerjaan Saat Ini (Gap Analysis)

| Komponen / File | Kondisi Saat Ini | Status | Gap & Perbaikan yang Diperlukan |
|---|---|---|---|
| `docker-compose.yml` | Sudah ada (Jaeger + RabbitMQ) | Perlu penyempurnaan | Kredensial RabbitMQ masih hardcoded (`guest`/`guest`); perlu baca dari `.env` (dengan fallback/example) dan tambah `healthcheck`. |
| `order_service.py` | Sudah ada versi dasar dari cuplikan PDF | Perlu perbaikan kritis | 1) **Bug `service.name`**: `TracerProvider()` belum memakai `Resource(service.name="order-service")`, sehingga di Jaeger UI muncul sebagai `unknown_service`.<br>2) Belum ada validasi/sanitasi input & auth endpoint.<br>3) Belum ada error handling (`try/except`), structured JSON logging, & konfigurasi DLX/DLQ pada queue.<br>4) Konfigurasi host/port/kredensial masih hardcoded. |
| `notification_service.py` | **Kosong (0 bytes)** | Belum dibuat | Perlu implementasi lengkap Consumer: `Resource(service.name="notification-service")`, W3C `extract`, Child Span (`SpanKind.CONSUMER`), structured JSON log (`trace_id`, `span_id`), exception handling (`record_exception` + `StatusCode.ERROR`), dan `basic_nack(requeue=False)` ke DLQ. |
| `requirements.txt` & `.venv` | `requirements.txt` tidak ada; `.venv` (Python 3.13.15) hanya berisi `pip` | Belum siap | Perlu membuat `requirements.txt` dan menginstal seluruh dependensi di `.venv`. |
| `.env.example` / `.gitignore` | Belum ada | Belum dibuat | Diperlukan untuk manajemen konfigurasi & secret berbasis environment variable (*Security by Design*). |
| Dead Letter Queue (DLQ) | Belum dideklarasikan | Belum dibuat | Tanpa `x-dead-letter-exchange`, `basic_nack(requeue=False)` akan membuang pesan alih-alih mengirim ke DLQ. Perlu deklarasi DLX + DLQ (`order_notifications_dlq`). |

---

## 3. Arsitektur & Alur Sistem

### 3.1 Architecture Diagram (SVG Interaktif)
Lihat diagram arsitektur interaktif pada: [architecture.svg](file:///d:/tugas-observability/docs/architecture.svg)

### 3.2 Sequence Diagram — End-to-End Trace Propagation & DLQ Flow (Mermaid)
```mermaid
sequenceDiagram
    autonumber
    actor Client as HTTP Client
    participant Order as Order Service (Producer)
    participant RMQ as RabbitMQ (order_notifications)
    participant DLQ as RabbitMQ DLQ (order_notifications_dlq)
    participant Notif as Notification Service (Consumer)
    participant Jaeger as Jaeger (OTLP :4317 / UI :16686)

    Client->>Order: POST /orders (JSON + X-API-Key)
    activate Order
    Order->>Order: Validasi Auth & Sanitasi Input
    Order->>Order: Start Root Span "POST /orders" (SERVER)
    Order->>Order: Start Child Span "publish_order_created" (PRODUCER)
    Order->>Order: W3C Inject traceparent ke AMQP headers
    Order->>RMQ: basic_publish(body, headers={traceparent})
    Order-->>Jaeger: Export Spans (service: order-service)
    Order-->>Client: 202 Accepted (order_id, trace_id)
    deactivate Order

    RMQ->>Notif: Deliver message + preserved AMQP headers
    activate Notif
    Notif->>Notif: W3C Extract parent_context dari headers
    Notif->>Notif: Start Child Span "process_notification" (CONSUMER)

    alt Pemrosesan Berhasil
        Notif->>Notif: Validasi payload & simulasi proses notifikasi
        Notif->>Notif: Print Structured JSON Log (trace_id, span_id)
        Notif->>RMQ: basic_ack(delivery_tag)
    else Terjadi Exception / Payload Invalid
        Notif->>Notif: span.record_exception(e) & set_status(ERROR)
        Notif->>Notif: Print Structured JSON Error Log (trace_id, span_id)
        Notif->>RMQ: basic_nack(delivery_tag, requeue=False)
        RMQ->>DLQ: Route via DLX ke order_notifications_dlq
    end

    Notif-->>Jaeger: Export Span (service: notification-service)
    deactivate Notif
```

### 3.3 Flowchart — Pemrosesan Consumer & Fault Tolerance (Mermaid)
```mermaid
flowchart TD
    A[Terima Pesan AMQP] --> B[Ambil properties.headers]
    B --> C[Extract W3C TraceContext via TextMapPropagator]
    C --> D[Mulai Child Span process_notification - CONSUMER]
    D --> E{Parse JSON & Validasi Payload}
    E -- Valid --> F[Set Span Attribute order.id]
    F --> G{Simulasi Error Flag?}
    G -- Tidak --> H[Log Structured JSON INFO + trace_id & span_id]
    H --> I[ch.basic_ack]
    I --> J[Selesai & Export Span ke Jaeger]
    E -- Invalid JSON / Field Kurang --> K[Tangkap Exception]
    G -- Ya / Error --> K
    K --> L[span.record_exception & set_status ERROR]
    L --> M[Log Structured JSON ERROR + trace_id & span_id]
    M --> N[ch.basic_nack requeue=False -> Masuk DLQ]
    N --> J
```

---

## 4. Kebutuhan Fungsional (Functional Requirements)

- **FR-01 (Infrastruktur Docker):** Menyediakan `docker-compose.yml` untuk Jaeger (`16686`, `4317`, `4318`, `COLLECTOR_OTLP_ENABLED=true`) dan RabbitMQ Management (`5672`, `15672`) dengan variabel lingkungan dari `.env`.
- **FR-02 (Producer & W3C Inject):** `order_service.py` mengekspos endpoint `POST /orders` dan `GET /health`:
  - Memvalidasi autentikasi (`X-API-Key` dari `.env`) dan memvalidasi payload (`order_id`: string non-kosong, `item`: string non-kosong, `amount`: angka positif).
  - Menginisialisasi OpenTelemetry `TracerProvider` dengan `Resource(attributes={"service.name": "order-service"})`.
  - Membentuk Root Span `POST /orders` (`SpanKind.SERVER`) dengan atribut `order.id`.
  - Membentuk Child Span `publish_order_created` (`SpanKind.PRODUCER`) dengan atribut `messaging.system="rabbitmq"` dan `messaging.destination="order_notifications"`.
  - Menyuntikkan W3C `traceparent` ke dictionary `headers` menggunakan `TraceContextTextMapPropagator().inject(carrier=headers)`.
  - Mempublikasikan pesan persisten ke RabbitMQ dan mencatat structured JSON log berisi `trace_id` & `span_id`.
- **FR-03 (Consumer & W3C Extract):** `notification_service.py`:
  - Menginisialisasi OpenTelemetry `TracerProvider` dengan `Resource(attributes={"service.name": "notification-service"})`.
  - Mengonsumsi pesan dari queue `order_notifications` (dengan deklarasi DLX/DLQ yang konsisten).
  - Mengekstrak `parent_context` dari `properties.headers` menggunakan `TraceContextTextMapPropagator().extract(carrier=headers)`.
  - Membuat Child Span `process_notification` (`context=parent_context`, `kind=SpanKind.CONSUMER`) agar terhubung kontinu dalam 1 Trace ID yang sama dengan Producer.
  - Mencetak structured JSON log ke stdout memuat `timestamp`, `level`, `service`, `message`, `trace_id` (32-hex), `span_id` (16-hex), dan `data`.
- **FR-04 (Error Handling & DLQ):**
  - Jika JSON rusak, field wajib tidak valid, atau dipicu simulasi error (mis. `"simulate_error": true` untuk uji verifikasi error tracing), Consumer wajib memanggil `consumer_span.record_exception(e)`, `consumer_span.set_status(StatusCode.ERROR, description=str(e))`, mencetak structured error log dengan `trace_id` & `span_id`, dan memanggil `ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)` sehingga RabbitMQ merutekan pesan ke `order_notifications_dlq`.
- **FR-05 (Skrip Uji & Panduan Evaluasi):**
  - Menyediakan skrip uji otomatis / perintah `curl` untuk: (a) happy path, (b) skenario error ke DLQ, dan (c) pengiriman batch request untuk menganalisis *queueing delay* dan *Tail Latency (P95/P99)* di Jaeger UI.

---

## 5. Kebutuhan Non-Fungsional (ISO/IEC 25010 & Security by Design)

1. **Security:**
   - Tidak ada kredensial, API key, atau secret yang di-hardcode di kode maupun `docker-compose.yml`; semua dibaca dari `.env` (dengan template `.env.example`).
   - Semua input HTTP dan pesan AMQP divalidasi tipe, panjang, dan formatnya (*OWASP Top 10: Input Validation*).
   - Autentikasi API Key (`X-API-Key`) diterapkan pada endpoint API menggunakan perbandingan konstan (`hmac.compare_digest`).
2. **Reliability & Fault Tolerance:**
   - Penanganan error eksplisit (`try/except/finally`) pada koneksi RabbitMQ, pemrosesan pesan, dan penutupan resource; tidak ada *silent fail*.
   - Pesan gagal tidak hilang (masuk ke `order_notifications_dlq`).
3. **Observability & Maintainability:**
   - Setiap layanan memiliki `service.name` eksplisit di OpenTelemetry `Resource`.
   - Structured JSON logging pada seluruh operasi penting di Producer maupun Consumer.
   - Setiap fungsi dilengkapi docstring (deskripsi, parameter, return, exception/error handling).

---

## 6. Rencana Pengujian (IEEE 829 Ringkas)

| ID | Skenario Uji | Input / Aksi | Ekspektasi Hasil |
|---|---|---|---|
| TC-01 | End-to-End Happy Path | `POST /orders` dengan payload valid (`ORD-1001`) | HTTP `202`; Jaeger UI menampilkan 1 Trace dengan 3 Span: `POST /orders` (`order-service`, `SERVER`) -> `publish_order_created` (`order-service`, `PRODUCER`) -> `process_notification` (`notification-service`, `CONSUMER`). Nilai `trace_id` pada JSON log Consumer identik dengan Jaeger UI. |
| TC-02 | Validasi Input & Auth | `POST /orders` tanpa API Key atau `amount <= 0` | HTTP `401` (tanpa API Key) atau HTTP `400` (payload invalid); pesan tidak dipublikasikan ke RabbitMQ. |
| TC-03 | Exception & DLQ Flow | `POST /orders` dengan `"simulate_error": true` (atau payload corrupt di queue) | Span `process_notification` di Jaeger bertanda `ERROR` dengan log exception; JSON log mencetak level `ERROR` + `trace_id`; pesan muncul di queue `order_notifications_dlq` pada RabbitMQ Management UI (`:15672`). |
| TC-04 | Analisis Tail Latency & Queueing Delay | Kirim batch 20 request berturut-turut (dengan sedikit jeda pemrosesan) | Timeline Jaeger UI memperlihatkan selisih waktu antara selesai `publish_order_created` dan mulai `process_notification` (*queueing delay*) serta distribusi durasi untuk evaluasi P95/P99. |

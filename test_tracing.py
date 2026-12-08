"""Skrip Verifikasi End-to-End Distributed Tracing, DLQ, dan Tail Latency (P95/P99).

Menjalankan seluruh skenario uji sesuai SRS (TC-01 s.d. TC-04):
1. TC-01: Happy Path (POST /orders -> 3 span dalam 1 Trace di Jaeger UI).
2. TC-02: Keamanan (401 tanpa X-API-Key) & Validasi Input (400 payload invalid).
3. TC-03: Exception & DLQ Flow (StatusCode.ERROR di Jaeger + pesan masuk DLQ RabbitMQ).
4. TC-04: Batch Request untuk analisis Queueing Delay & Tail Latency (P50/P95/P99).
"""

from __future__ import annotations

import math
import os
import sys
import time
from typing import Any

from dotenv import load_dotenv
import pika
import requests

load_dotenv()


def get_required_env(name: str) -> str:
    """Membaca environment variable wajib dari .env.

    Args:
        name: Nama environment variable.

    Returns:
        Nilai string yang sudah di-strip.

    Raises:
        RuntimeError: Jika variable tidak ditemukan atau kosong.
    """
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError(f"Environment variable wajib '{name}' belum diset di .env.")
    return value


ORDER_HOST = os.getenv("ORDER_SERVICE_HOST", "127.0.0.1").strip()
ORDER_PORT = os.getenv("ORDER_SERVICE_PORT", "5000").strip()
ORDER_BASE_URL = f"http://{ORDER_HOST}:{ORDER_PORT}"
ORDER_API_KEY = get_required_env("ORDER_API_KEY")

JAEGER_API_URL = os.getenv("JAEGER_API_URL", "http://localhost:16686").strip()
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost").strip()
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", "5672").strip())
RABBITMQ_MGMT_URL = os.getenv("RABBITMQ_MGMT_URL", "http://localhost:15672").strip()
RABBITMQ_USER = get_required_env("RABBITMQ_DEFAULT_USER")
RABBITMQ_PASS = get_required_env("RABBITMQ_DEFAULT_PASS")
DLQ_NAME = os.getenv("RABBITMQ_DLQ_NAME", "order_notifications_dlq").strip()


def get_dlq_message_count_realtime(queue_name: str, timeout_s: float = 5.0) -> int:
    """Membaca jumlah pesan di DLQ secara real-time melalui AMQP passive declare.

    Args:
        queue_name: Nama Dead Letter Queue.
        timeout_s: Batas waktu retry menunggu pesan masuk ke DLQ.

    Returns:
        Jumlah pesan aktual di dalam queue saat ini.
    """
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    params = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=credentials,
        socket_timeout=5,
    )
    deadline = time.time() + timeout_s
    last_count = 0
    while time.time() < deadline:
        conn: pika.BlockingConnection | None = None
        try:
            conn = pika.BlockingConnection(params)
            ch = conn.channel()
            result = ch.queue_declare(queue=queue_name, passive=True)
            last_count = int(result.method.message_count)
            if last_count >= 1:
                return last_count
        finally:
            if conn is not None and conn.is_open:
                conn.close()
        time.sleep(0.3)
    return last_count


def fetch_jaeger_trace(trace_id: str, expected_spans: int = 3, timeout_s: float = 12.0) -> dict[str, Any]:
    """Mengambil data trace dari Jaeger HTTP API dengan retry hingga span terkumpul.

    Args:
        trace_id: Trace ID 32-karakter heksadesimal.
        expected_spans: Jumlah minimum span yang diharapkan dalam 1 trace.
        timeout_s: Batas waktu tunggu dalam detik.

    Returns:
        Objek trace pertama dari respons Jaeger API.

    Raises:
        AssertionError: Jika trace tidak ditemukan atau jumlah span kurang dari target.
    """
    deadline = time.time() + timeout_s
    last_trace: dict[str, Any] | None = None
    url = f"{JAEGER_API_URL}/api/traces/{trace_id}"

    while time.time() < deadline:
        try:
            resp = requests.get(url, timeout=3)
            if resp.status_code == 200:
                data = resp.json().get("data", [])
                if data:
                    last_trace = data[0]
                    if len(last_trace.get("spans", [])) >= expected_spans:
                        return last_trace
        except requests.RequestException:
            pass
        time.sleep(0.5)

    span_count = len(last_trace.get("spans", [])) if last_trace else 0
    raise AssertionError(
        f"Trace {trace_id} belum memiliki {expected_spans} span setelah {timeout_s}s "
        f"(ditemukan: {span_count}). Pastikan Jaeger & Notification Service aktif."
    )


def get_span_tag(span: dict[str, Any], key: str) -> Any:
    """Mengambil nilai tag tertentu dari objek span Jaeger.

    Args:
        span: Dictionary span dari Jaeger API.
        key: Nama key tag (misalnya 'span.kind' atau 'error').

    Returns:
        Nilai tag jika ditemukan, atau None.
    """
    for tag in span.get("tags", []):
        if tag.get("key") == key:
            return tag.get("value")
    return None


def percentile(values: list[float], p: float) -> float:
    """Menghitung persentil ke-p dari daftar nilai numerik.

    Args:
        values: Daftar nilai durasi dalam milidetik.
        p: Persentil (0-100), misal 50, 95, atau 99.

    Returns:
        Nilai persentil dalam milidetik.
    """
    if not values:
        return 0.0
    sorted_vals = sorted(values)
    index = max(0, math.ceil((p / 100.0) * len(sorted_vals)) - 1)
    return sorted_vals[index]


def run_tc01_happy_path() -> None:
    """TC-01: Verifikasi end-to-end 3 span (SERVER -> PRODUCER -> CONSUMER) dalam 1 Trace."""
    print("\n=== [TC-01] End-to-End Happy Path ===")
    payload = {
        "order_id": "ORD-1001",
        "item": "Buku Diktat Scalable",
        "amount": 150000,
    }
    resp = requests.post(
        f"{ORDER_BASE_URL}/orders",
        headers={"Content-Type": "application/json", "X-API-Key": ORDER_API_KEY},
        json=payload,
        timeout=5,
    )
    assert resp.status_code == 202, f"Expected 202, got {resp.status_code}: {resp.text}"
    body = resp.json()
    trace_id = body["trace_id"]
    print(f"POST /orders OK (202) | order_id={body['order_id']} | trace_id={trace_id}")

    trace_data = fetch_jaeger_trace(trace_id, expected_spans=3)
    processes = trace_data.get("processes", {})
    spans_summary: dict[str, tuple[str, Any]] = {}
    for span in trace_data.get("spans", []):
        service = processes.get(span["processID"], {}).get("serviceName")
        kind = get_span_tag(span, "span.kind")
        spans_summary[span["operationName"]] = (service, kind)
        print(
            f"  - Span: {span['operationName']} | Service: {service} | "
            f"SpanKind: {kind} | Duration: {span['duration'] / 1000:.2f} ms"
        )

    assert spans_summary.get("POST /orders") == ("order-service", "server")
    assert spans_summary.get("publish_order_created") == ("order-service", "producer")
    assert spans_summary.get("process_notification") == ("notification-service", "consumer")
    print("[PASS] TC-01: Hierarki 3 span terverifikasi dalam 1 Trace di Jaeger!")


def run_tc02_security_and_validation() -> None:
    """TC-02: Verifikasi autentikasi X-API-Key (401) dan validasi payload (400)."""
    print("\n=== [TC-02] Security (Auth) & Input Validation ===")
    unauth = requests.post(
        f"{ORDER_BASE_URL}/orders",
        headers={"Content-Type": "application/json"},
        json={"order_id": "ORD-UNAUTH", "item": "Test", "amount": 1000},
        timeout=5,
    )
    assert unauth.status_code == 401, f"Expected 401 without API key, got {unauth.status_code}"
    print("  - Tanpa X-API-Key -> HTTP 401 (OK)")

    invalid = requests.post(
        f"{ORDER_BASE_URL}/orders",
        headers={"Content-Type": "application/json", "X-API-Key": ORDER_API_KEY},
        json={"order_id": "INVALID ID!!", "item": "", "amount": -500},
        timeout=5,
    )
    assert invalid.status_code == 400, f"Expected 400 on invalid payload, got {invalid.status_code}"
    print("  - Payload invalid -> HTTP 400 (OK)")
    print("[PASS] TC-02: Security & Input Validation terverifikasi!")


def run_tc03_error_and_dlq() -> None:
    """TC-03: Verifikasi pencatatan StatusCode.ERROR pada span dan routing ke DLQ."""
    print("\n=== [TC-03] Consumer Exception, StatusCode.ERROR & DLQ ===")
    payload = {
        "order_id": "ORD-ERR-01",
        "item": "Uji Kegagalan Notifikasi",
        "amount": 50000,
        "simulate_error": True,
    }
    resp = requests.post(
        f"{ORDER_BASE_URL}/orders",
        headers={"Content-Type": "application/json", "X-API-Key": ORDER_API_KEY},
        json=payload,
        timeout=5,
    )
    assert resp.status_code == 202, f"Expected 202, got {resp.status_code}: {resp.text}"
    trace_id = resp.json()["trace_id"]
    print(f"POST /orders (simulate_error=True) OK | trace_id={trace_id}")

    trace_data = fetch_jaeger_trace(trace_id, expected_spans=3)
    consumer_spans = [
        s for s in trace_data.get("spans", []) if s["operationName"] == "process_notification"
    ]
    assert consumer_spans, "Span process_notification tidak ditemukan."
    consumer_span = consumer_spans[0]
    is_error = get_span_tag(consumer_span, "error")
    status_code = get_span_tag(consumer_span, "otel.status_code")
    assert is_error is True or status_code == "ERROR", (
        f"Span consumer tidak memiliki status error: tags={consumer_span.get('tags')}"
    )
    print(f"  - Jaeger Consumer Span: error={is_error}, otel.status_code={status_code} (OK)")

    # Baca jumlah pesan DLQ secara real-time lewat AMQP (hindari delay cache 5s Management UI)
    dlq_messages = get_dlq_message_count_realtime(DLQ_NAME, timeout_s=5.0)
    print(f"  - RabbitMQ DLQ '{DLQ_NAME}' real-time messages={dlq_messages}")
    assert dlq_messages >= 1, f"Pesan gagal tidak ditemukan di DLQ '{DLQ_NAME}'."
    print("[PASS] TC-03: Exception tracing & Dead Letter Queue terverifikasi!")


def run_tc04_tail_latency_batch(batch_size: int = 15) -> None:
    """TC-04: Kirim batch request untuk analisis Queueing Delay & Tail Latency (P95/P99).

    Args:
        batch_size: Jumlah request berturut-turut untuk sampel latensi.
    """
    print(f"\n=== [TC-04] Batch Load Test ({batch_size} Requests) — Queueing Delay & P95/P99 ===")
    trace_ids: list[str] = []
    for idx in range(1, batch_size + 1):
        payload = {
            "order_id": f"ORD-BATCH-{idx:03d}",
            "item": f"Item Uji Latency #{idx}",
            "amount": 100000 + idx * 1000,
            "delay_ms": 60,  # Simulasi pemrosesan 60ms agar queueing delay terlihat jelas
        }
        resp = requests.post(
            f"{ORDER_BASE_URL}/orders",
            headers={"Content-Type": "application/json", "X-API-Key": ORDER_API_KEY},
            json=payload,
            timeout=5,
        )
        assert resp.status_code == 202, f"Batch #{idx} gagal: {resp.status_code}"
        trace_ids.append(resp.json()["trace_id"])

    e2e_ms_list: list[float] = []
    queue_delay_ms_list: list[float] = []
    consumer_ms_list: list[float] = []

    for tid in trace_ids:
        trace_data = fetch_jaeger_trace(tid, expected_spans=3, timeout_s=15.0)
        by_op = {s["operationName"]: s for s in trace_data["spans"]}
        root = by_op["POST /orders"]
        pub = by_op["publish_order_created"]
        cons = by_op["process_notification"]

        pub_end_us = pub["startTime"] + pub["duration"]
        cons_start_us = cons["startTime"]
        cons_end_us = cons["startTime"] + cons["duration"]

        queue_delay_ms = max(0.0, (cons_start_us - pub_end_us) / 1000.0)
        consumer_ms = cons["duration"] / 1000.0
        e2e_ms = max(0.0, (cons_end_us - root["startTime"]) / 1000.0)

        queue_delay_ms_list.append(queue_delay_ms)
        consumer_ms_list.append(consumer_ms)
        e2e_ms_list.append(e2e_ms)

    print(
        f"  Queueing Delay (ms)   -> P50: {percentile(queue_delay_ms_list, 50):.2f} | "
        f"P95: {percentile(queue_delay_ms_list, 95):.2f} | P99: {percentile(queue_delay_ms_list, 99):.2f}"
    )
    print(
        f"  Consumer Exec (ms)    -> P50: {percentile(consumer_ms_list, 50):.2f} | "
        f"P95: {percentile(consumer_ms_list, 95):.2f} | P99: {percentile(consumer_ms_list, 99):.2f}"
    )
    print(
        f"  End-to-End Total (ms) -> P50: {percentile(e2e_ms_list, 50):.2f} | "
        f"P95: {percentile(e2e_ms_list, 95):.2f} | P99: {percentile(e2e_ms_list, 99):.2f}"
    )
    print("[PASS] TC-04: Metrik Queueing Delay & Tail Latency (P95/P99) berhasil dihitung!")


def main() -> int:
    """Menjalankan seluruh suite pengujian secara berurutan.

    Returns:
        Exit code 0 jika semua pengujian lulus, 1 jika terjadi kegagalan.
    """
    try:
        run_tc01_happy_path()
        run_tc02_security_and_validation()
        run_tc03_error_and_dlq()
        run_tc04_tail_latency_batch(batch_size=15)
        print("\nSemua pengujian (TC-01 s.d. TC-04) LULUS!")
        print(f"Buka Jaeger UI untuk inspeksi visual: {JAEGER_API_URL}")
        print(f"Buka RabbitMQ UI untuk inspeksi DLQ:  {RABBITMQ_MGMT_URL}")
        return 0
    except Exception as exc:
        print(f"\n[FAIL] Pengujian gagal: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

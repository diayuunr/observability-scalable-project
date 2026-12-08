"""Notification Service (Consumer / Worker).

Mengonsumsi pesan dari RabbitMQ, mengekstrak W3C TraceContext (traceparent)
dari AMQP headers, membuat Child Span (SpanKind.CONSUMER) yang terhubung ke
Root Span Producer, mencetak structured JSON log dengan korelasi trace_id &
span_id, serta menangani eksepsi (StatusCode.ERROR + routing ke Dead Letter Queue).
"""

from __future__ import annotations

import atexit
from datetime import datetime, timezone
import json
import math
import os
import re
import time
from typing import Any

from dotenv import load_dotenv
import pika
from pika.adapters.blocking_connection import BlockingChannel
from pika.exceptions import AMQPError
from pika.spec import Basic, BasicProperties
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import SpanKind, StatusCode
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

load_dotenv()

ORDER_ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


def get_required_env(name: str) -> str:
    """Membaca environment variable wajib dan gagal cepat jika kosong.

    Args:
        name: Nama environment variable yang harus tersedia.

    Returns:
        Nilai string environment variable yang sudah di-strip.

    Raises:
        RuntimeError: Jika environment variable tidak diset atau kosong.
    """
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError(
            f"Environment variable wajib '{name}' belum diset. "
            "Salin .env.example menjadi .env dan lengkapi nilainya."
        )
    return value


def get_int_env(name: str, default: int) -> int:
    """Membaca environment variable bertipe integer dengan validasi eksplisit.

    Args:
        name: Nama environment variable.
        default: Nilai default jika variable tidak diset.

    Returns:
        Nilai integer hasil konversi.

    Raises:
        RuntimeError: Jika nilai tidak dapat dikonversi menjadi integer.
    """
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    try:
        return int(raw.strip())
    except ValueError as exc:
        raise RuntimeError(
            f"Environment variable '{name}' harus berupa integer, ditemukan: {raw!r}"
        ) from exc


# Konfigurasi layanan dari environment variables (.env)
SERVICE_NAME = os.getenv("NOTIFICATION_SERVICE_NAME", "notification-service").strip()
OTLP_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "localhost:4317").strip()
OTLP_INSECURE = os.getenv("OTEL_EXPORTER_OTLP_INSECURE", "true").strip().lower() == "true"

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost").strip()
RABBITMQ_PORT = get_int_env("RABBITMQ_PORT", 5672)
RABBITMQ_USER = get_required_env("RABBITMQ_DEFAULT_USER")
RABBITMQ_PASS = get_required_env("RABBITMQ_DEFAULT_PASS")
QUEUE_NAME = os.getenv("RABBITMQ_QUEUE_NAME", "order_notifications").strip()
DLX_NAME = os.getenv("RABBITMQ_DLX_NAME", "order_notifications_dlx").strip()
DLQ_NAME = os.getenv("RABBITMQ_DLQ_NAME", "order_notifications_dlq").strip()
DLQ_ROUTING_KEY = os.getenv("RABBITMQ_DLQ_ROUTING_KEY", "order_notifications_dlq").strip()


def init_tracer(service_name: str, endpoint: str, insecure: bool) -> tuple[TracerProvider, trace.Tracer]:
    """Menginisialisasi OpenTelemetry TracerProvider dengan service.name eksplisit.

    Args:
        service_name: Nama service yang akan tampil di Jaeger UI.
        endpoint: Alamat OTLP gRPC collector (contoh: localhost:4317).
        insecure: True jika koneksi gRPC tanpa TLS (local dev).

    Returns:
        Tuple berisi (TracerProvider, Tracer).
    """
    resource = Resource.create({"service.name": service_name})
    provider = TracerProvider(resource=resource)
    exporter = OTLPSpanExporter(endpoint=endpoint, insecure=insecure)
    processor = BatchSpanProcessor(exporter)
    provider.add_span_processor(processor)
    trace.set_tracer_provider(provider)
    atexit.register(provider.shutdown)
    return provider, trace.get_tracer(service_name)


def log_structured(
    level: str,
    message: str,
    trace_id: int | None = None,
    span_id: int | None = None,
    extra_data: dict[str, Any] | None = None,
) -> None:
    """Mencetak log terstruktur dalam format JSON untuk korelasi dengan Jaeger UI.

    Args:
        level: Tingkat log (INFO, WARNING, ERROR).
        message: Pesan utama log.
        trace_id: Integer 128-bit Trace ID dari span aktif (opsional).
        span_id: Integer 64-bit Span ID dari span aktif (opsional).
        extra_data: Data tambahan terstruktur untuk konteks log (opsional).

    Returns:
        None.
    """
    log_payload = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "level": level,
        "service": SERVICE_NAME,
        "message": message,
        "trace_id": f"{trace_id:032x}" if trace_id else None,
        "span_id": f"{span_id:016x}" if span_id else None,
        "data": extra_data or {},
    }
    print(json.dumps(log_payload, ensure_ascii=False), flush=True)


def extract_amqp_headers(properties: BasicProperties | None) -> dict[str, str]:
    """Menormalisasi AMQP headers menjadi dict[str, str] untuk TextMapPropagator.

    Args:
        properties: Properti pesan AMQP dari pika.

    Returns:
        Dictionary string headers yang aman untuk proses ekstraksi W3C TraceContext.
    """
    raw_headers = properties.headers if properties and properties.headers else {}
    normalized: dict[str, str] = {}
    for key, value in raw_headers.items():
        norm_key = key.decode("utf-8", errors="replace") if isinstance(key, bytes) else str(key)
        if isinstance(value, bytes):
            norm_val = value.decode("utf-8", errors="replace")
        else:
            norm_val = str(value)
        normalized[norm_key] = norm_val
    return normalized


def parse_and_validate_event(body: bytes) -> dict[str, Any]:
    """Mem-parsing dan memvalidasi isi pesan AMQP sebelum diproses worker.

    Args:
        body: Payload mentah (bytes) dari antrean RabbitMQ.

    Returns:
        Dictionary event pesanan yang valid.

    Raises:
        ValueError: Jika JSON corrupt atau field wajib tidak memenuhi ketentuan.
    """
    try:
        decoded = body.decode("utf-8")
        event = json.loads(decoded)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"Malformed JSON payload: {exc}") from exc

    if not isinstance(event, dict):
        raise ValueError("Event payload harus berupa objek JSON.")

    order_id = event.get("order_id")
    if not isinstance(order_id, str) or not ORDER_ID_PATTERN.match(order_id.strip()):
        raise ValueError("Field 'order_id' hilang atau formatnya tidak valid.")

    item = event.get("item")
    if not isinstance(item, str) or not item.strip():
        raise ValueError("Field 'item' hilang atau kosong.")

    amount = event.get("amount")
    if isinstance(amount, bool) or not isinstance(amount, (int, float)) or not math.isfinite(amount) or amount <= 0:
        raise ValueError("Field 'amount' harus berupa angka positif.")

    delay_ms = event.get("delay_ms", 0)
    if isinstance(delay_ms, bool) or not isinstance(delay_ms, int) or not (0 <= delay_ms <= 5000):
        raise ValueError("Field 'delay_ms' harus integer antara 0-5000.")

    return event


def declare_rabbitmq_topology(channel: BlockingChannel) -> None:
    """Mendeklarasikan Dead Letter Exchange, DLQ, dan queue utama secara idempoten.

    Args:
        channel: Channel AMQP aktif menuju RabbitMQ.

    Returns:
        None.
    """
    channel.exchange_declare(exchange=DLX_NAME, exchange_type="direct", durable=True)
    channel.queue_declare(queue=DLQ_NAME, durable=True)
    channel.queue_bind(exchange=DLX_NAME, queue=DLQ_NAME, routing_key=DLQ_ROUTING_KEY)
    channel.queue_declare(
        queue=QUEUE_NAME,
        durable=True,
        arguments={
            "x-dead-letter-exchange": DLX_NAME,
            "x-dead-letter-routing-key": DLQ_ROUTING_KEY,
        },
    )


tracer_provider, tracer = init_tracer(SERVICE_NAME, OTLP_ENDPOINT, OTLP_INSECURE)


def callback(
    ch: BlockingChannel,
    method: Basic.Deliver,
    properties: BasicProperties,
    body: bytes,
) -> None:
    """Callback pemrosesan pesan AMQP dengan W3C TraceContext extraction & DLQ handling.

    Args:
        ch: Channel RabbitMQ tempat pesan diterima.
        method: Metadata pengiriman pesan (delivery_tag, routing_key, dll.).
        properties: Properti AMQP termasuk headers berisi W3C traceparent.
        body: Payload mentah pesan dalam bytes.

    Returns:
        None.
    """
    # 1. Ambil & normalisasi headers dari pesan AMQP (carrier)
    headers = extract_amqp_headers(properties)

    # 2. Extract W3C Trace Context dari headers
    parent_context = TraceContextTextMapPropagator().extract(carrier=headers)

    # 3. Buat Child Span (CONSUMER) yang terhubung kontinu ke Root/Producer Span
    with tracer.start_as_current_span(
        "process_notification",
        context=parent_context,
        kind=SpanKind.CONSUMER,
    ) as consumer_span:
        ctx = consumer_span.get_span_context()
        trace_id = ctx.trace_id
        span_id = ctx.span_id

        consumer_span.set_attribute("messaging.system", "rabbitmq")
        consumer_span.set_attribute("messaging.destination", QUEUE_NAME)
        consumer_span.set_attribute("messaging.destination.name", QUEUE_NAME)
        consumer_span.set_attribute("messaging.operation", "process")

        try:
            order_event = parse_and_validate_event(body)
            consumer_span.set_attribute("order.id", order_event["order_id"])

            # Simulasi waktu proses notifikasi bila diminta (untuk analisis queueing delay & P95/P99)
            delay_ms = order_event.get("delay_ms", 0)
            if delay_ms > 0:
                consumer_span.set_attribute("notification.simulated_delay_ms", delay_ms)
                time.sleep(delay_ms / 1000.0)

            # Simulasi error pemrosesan untuk verifikasi StatusCode.ERROR & Dead Letter Queue
            if order_event.get("simulate_error") is True:
                raise RuntimeError(
                    f"Simulated notification delivery failure for order {order_event['order_id']}"
                )

            log_structured(
                "INFO",
                "Notification processed successfully",
                trace_id,
                span_id,
                order_event,
            )
            ch.basic_ack(delivery_tag=method.delivery_tag)

        except Exception as exc:
            # Penanganan Fault Tolerance: catat exception & status ERROR pada span lalu rute ke DLQ
            consumer_span.record_exception(exc)
            consumer_span.set_status(StatusCode.ERROR, description=str(exc))
            log_structured(
                "ERROR",
                f"Failed to process notification: {exc}",
                trace_id,
                span_id,
                {
                    "delivery_tag": method.delivery_tag,
                    "routed_to_dlq": DLQ_NAME,
                },
            )
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)


def start_consumer() -> None:
    """Menjalankan worker RabbitMQ Consumer hingga dihentikan secara aman.

    Returns:
        None.

    Raises:
        AMQPError: Jika gagal membangun koneksi awal ke RabbitMQ.
    """
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    params = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=credentials,
        heartbeat=60,
        blocked_connection_timeout=30,
    )
    connection: pika.BlockingConnection | None = None
    try:
        connection = pika.BlockingConnection(params)
        channel = connection.channel()
        declare_rabbitmq_topology(channel)
        channel.basic_qos(prefetch_count=1)
        channel.basic_consume(
            queue=QUEUE_NAME,
            on_message_callback=callback,
            auto_ack=False,
        )

        log_structured(
            "INFO",
            "Notification Service Consumer started. Waiting for messages...",
            extra_data={
                "queue": QUEUE_NAME,
                "dlq": DLQ_NAME,
                "otlp_endpoint": OTLP_ENDPOINT,
            },
        )
        channel.start_consuming()
    except KeyboardInterrupt:
        log_structured("INFO", "Notification Service Consumer shutting down gracefully")
    except (AMQPError, OSError) as exc:
        log_structured("ERROR", f"RabbitMQ connection error: {exc}")
        raise
    finally:
        tracer_provider.force_flush()
        if connection is not None and connection.is_open:
            connection.close()


if __name__ == "__main__":
    start_consumer()

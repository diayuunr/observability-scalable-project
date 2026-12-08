"""Order Service (Producer / HTTP Entry Point).

Menerima HTTP POST /orders, memvalidasi autentikasi & payload, membuat Root Span
(SpanKind.SERVER) dan Producer Span (SpanKind.PRODUCER), menyuntikkan W3C
TraceContext (traceparent) ke AMQP headers, lalu mempublikasikan event ke RabbitMQ.
"""

from __future__ import annotations

import atexit
from datetime import datetime, timezone
from functools import wraps
import hmac
import json
import math
import os
import re
from typing import Any, Callable

from dotenv import load_dotenv
from flask import Flask, Response, jsonify, request
import pika
from pika.exceptions import AMQPError
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import SpanKind, StatusCode
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

load_dotenv()

ORDER_ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
CONTROL_CHARS_PATTERN = re.compile(r"[\x00-\x1f\x7f]+")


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
SERVICE_NAME = os.getenv("ORDER_SERVICE_NAME", "order-service").strip()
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

ORDER_API_KEY = get_required_env("ORDER_API_KEY")
FLASK_HOST = os.getenv("ORDER_SERVICE_HOST", "127.0.0.1").strip()
FLASK_PORT = get_int_env("ORDER_SERVICE_PORT", 5000)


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
    """Mencetak log terstruktur dalam format JSON beserta korelasi trace_id & span_id.

    Args:
        level: Tingkat log (INFO, WARNING, ERROR).
        message: Pesan utama log.
        trace_id: Integer 128-bit Trace ID dari span aktif (opsional).
        span_id: Integer 64-bit Span ID dari span aktif (opsional).
        extra_data: Data tambahan terstruktur untuk konteks log (opsional).

    Returns:
        None.
    """
    payload = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "level": level,
        "service": SERVICE_NAME,
        "message": message,
        "trace_id": f"{trace_id:032x}" if trace_id else None,
        "span_id": f"{span_id:016x}" if span_id else None,
        "data": extra_data or {},
    }
    print(json.dumps(payload, ensure_ascii=False), flush=True)


def require_api_key(handler: Callable[..., tuple[Response, int]]) -> Callable[..., tuple[Response, int]]:
    """Decorator autentikasi API Key menggunakan perbandingan waktu-konstan.

    Args:
        handler: Fungsi route Flask yang akan dilindungi.

    Returns:
        Fungsi wrapper yang memvalidasi header X-API-Key sebelum menjalankan handler.
    """
    @wraps(handler)
    def wrapper(*args: Any, **kwargs: Any) -> tuple[Response, int]:
        provided_key = request.headers.get("X-API-Key", "")
        if not provided_key or not hmac.compare_digest(provided_key, ORDER_API_KEY):
            log_structured(
                "WARNING",
                "Unauthorized request rejected",
                extra_data={"path": request.path, "remote_addr": request.remote_addr},
            )
            return jsonify({"error": "Unauthorized: invalid or missing X-API-Key"}), 401
        return handler(*args, **kwargs)

    return wrapper


def validate_and_sanitize_order(raw_payload: Any) -> dict[str, Any]:
    """Memvalidasi dan men-sanitize payload pesanan masuk (OWASP Input Validation).

    Args:
        raw_payload: Objek hasil parsing JSON dari HTTP request body.

    Returns:
        Dictionary pesanan yang bersih dan tervalidasi.

    Raises:
        ValueError: Jika tipe data, format, atau rentang nilai field tidak valid.
    """
    if not isinstance(raw_payload, dict):
        raise ValueError("Payload harus berupa objek JSON yang valid.")

    raw_order_id = raw_payload.get("order_id")
    if not isinstance(raw_order_id, str) or not ORDER_ID_PATTERN.match(raw_order_id.strip()):
        raise ValueError(
            "Field 'order_id' wajib berupa string alfanumerik/'-'/'_' (1-64 karakter)."
        )
    order_id = raw_order_id.strip()

    raw_item = raw_payload.get("item")
    if not isinstance(raw_item, str):
        raise ValueError("Field 'item' wajib berupa string.")
    sanitized_item = CONTROL_CHARS_PATTERN.sub(" ", raw_item).strip()
    if not (1 <= len(sanitized_item) <= 200):
        raise ValueError("Field 'item' wajib berisi 1-200 karakter setelah sanitasi.")

    raw_amount = raw_payload.get("amount")
    if isinstance(raw_amount, bool) or not isinstance(raw_amount, (int, float)):
        raise ValueError("Field 'amount' wajib berupa angka positif.")
    if not math.isfinite(raw_amount) or raw_amount <= 0 or raw_amount > 1_000_000_000_000:
        raise ValueError("Field 'amount' harus bernilai antara > 0 dan <= 1.000.000.000.000.")

    simulate_error = raw_payload.get("simulate_error", False)
    if not isinstance(simulate_error, bool):
        raise ValueError("Field opsional 'simulate_error' harus berupa boolean.")

    delay_ms = raw_payload.get("delay_ms", 0)
    if isinstance(delay_ms, bool) or not isinstance(delay_ms, int) or not (0 <= delay_ms <= 5000):
        raise ValueError("Field opsional 'delay_ms' harus berupa integer 0-5000.")

    return {
        "order_id": order_id,
        "item": sanitized_item,
        "amount": raw_amount,
        "simulate_error": simulate_error,
        "delay_ms": delay_ms,
    }


def declare_rabbitmq_topology(channel: pika.adapters.blocking_connection.BlockingChannel) -> None:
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


def publish_to_rabbitmq(order_data: dict[str, Any], headers: dict[str, str]) -> None:
    """Mempublikasikan pesan pesanan beserta W3C TraceContext headers ke RabbitMQ.

    Args:
        order_data: Payload pesanan yang sudah divalidasi dan di-sanitize.
        headers: Dictionary AMQP headers berisi W3C traceparent/tracestate.

    Returns:
        None.

    Raises:
        AMQPError: Jika koneksi atau publikasi ke RabbitMQ gagal.
    """
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    params = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=credentials,
        socket_timeout=5,
        blocked_connection_timeout=5,
    )
    connection: pika.BlockingConnection | None = None
    try:
        connection = pika.BlockingConnection(params)
        channel = connection.channel()
        declare_rabbitmq_topology(channel)

        properties = pika.BasicProperties(
            headers=headers,
            content_type="application/json",
            delivery_mode=2,  # Persistent message
        )
        channel.basic_publish(
            exchange="",
            routing_key=QUEUE_NAME,
            body=json.dumps(order_data),
            properties=properties,
        )
    finally:
        if connection is not None and connection.is_open:
            connection.close()


tracer_provider, tracer = init_tracer(SERVICE_NAME, OTLP_ENDPOINT, OTLP_INSECURE)
app = Flask(__name__)


@app.route("/health", methods=["GET"])
@require_api_key
def health_check() -> tuple[Response, int]:
    """Endpoint pemeriksaan kesiapan Order Service (terproteksi API Key).

    Returns:
        JSON status layanan dengan HTTP 200.
    """
    return jsonify({"status": "healthy", "service": SERVICE_NAME}), 200


@app.route("/orders", methods=["POST"])
@require_api_key
def create_order() -> tuple[Response, int]:
    """Menerima pesanan baru, membuat Root & Producer Span, dan publish ke RabbitMQ.

    Returns:
        Tuple (JSON Response, HTTP Status Code):
            - 202 jika event berhasil dipublikasikan.
            - 400 jika input payload tidak valid.
            - 503 jika message broker RabbitMQ gagal dihubungi.
    """
    with tracer.start_as_current_span("POST /orders", kind=SpanKind.SERVER) as root_span:
        root_ctx = root_span.get_span_context()
        root_span.set_attribute("http.method", "POST")
        root_span.set_attribute("http.route", "/orders")

        raw_body = request.get_json(silent=True)
        try:
            order_data = validate_and_sanitize_order(raw_body)
        except ValueError as exc:
            root_span.record_exception(exc)
            root_span.set_status(StatusCode.ERROR, description=str(exc))
            log_structured(
                "WARNING",
                f"Invalid order payload: {exc}",
                root_ctx.trace_id,
                root_ctx.span_id,
            )
            return jsonify({"error": str(exc)}), 400

        root_span.set_attribute("order.id", order_data["order_id"])

        with tracer.start_as_current_span(
            "publish_order_created",
            kind=SpanKind.PRODUCER,
        ) as pub_span:
            pub_ctx = pub_span.get_span_context()
            headers: dict[str, str] = {}
            # Inject W3C TraceContext aktif (traceparent) ke AMQP headers
            TraceContextTextMapPropagator().inject(carrier=headers)

            pub_span.set_attribute("messaging.system", "rabbitmq")
            pub_span.set_attribute("messaging.destination", QUEUE_NAME)
            pub_span.set_attribute("messaging.destination.name", QUEUE_NAME)
            pub_span.set_attribute("messaging.operation", "publish")
            pub_span.set_attribute("order.id", order_data["order_id"])

            try:
                publish_to_rabbitmq(order_data, headers)
            except (AMQPError, OSError) as exc:
                pub_span.record_exception(exc)
                pub_span.set_status(StatusCode.ERROR, description=str(exc))
                root_span.record_exception(exc)
                root_span.set_status(StatusCode.ERROR, description="Failed to publish to broker")
                log_structured(
                    "ERROR",
                    f"Failed to publish order event to RabbitMQ: {exc}",
                    pub_ctx.trace_id,
                    pub_ctx.span_id,
                    {"order_id": order_data["order_id"]},
                )
                return jsonify({"error": "Message broker unavailable"}), 503

            log_structured(
                "INFO",
                "Order event published to RabbitMQ",
                pub_ctx.trace_id,
                pub_ctx.span_id,
                {
                    "order_id": order_data["order_id"],
                    "queue": QUEUE_NAME,
                    "traceparent": headers.get("traceparent"),
                },
            )

        return (
            jsonify(
                {
                    "status": "Order created & event published",
                    "order_id": order_data["order_id"],
                    "trace_id": f"{root_ctx.trace_id:032x}",
                }
            ),
            202,
        )


if __name__ == "__main__":
    log_structured(
        "INFO",
        "Starting Order Service",
        extra_data={"host": FLASK_HOST, "port": FLASK_PORT, "otlp_endpoint": OTLP_ENDPOINT},
    )
    app.run(host=FLASK_HOST, port=FLASK_PORT, debug=False)

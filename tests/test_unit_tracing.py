"""Unit & Integration Test lokal (tanpa perlu koneksi broker eksternal).

Memverifikasi:
1. W3C TraceContext propagation (inject -> AMQP headers -> extract -> 3-span hierarchy).
2. Resource service.name eksplisit ('order-service' & 'notification-service').
3. Autentikasi X-API-Key (401) dan validasi/sanitasi input (400).
4. Penanganan exception Consumer: StatusCode.ERROR, record_exception, basic_nack(requeue=False),
   dan structured JSON log dengan trace_id & span_id yang cocok persis.
"""

from __future__ import annotations

import json
import os
from unittest.mock import MagicMock, patch

from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind, StatusCode
import pika

import notification_service
import order_service


def make_in_memory_tracer(service_name: str) -> tuple[InMemorySpanExporter, object]:
    """Membuat TracerProvider in-memory dengan service.name eksplisit untuk pengujian.

    Args:
        service_name: Nilai atribut Resource service.name.

    Returns:
        Tuple (InMemorySpanExporter, Tracer).
    """
    exporter = InMemorySpanExporter()
    provider = TracerProvider(resource=Resource.create({"service.name": service_name}))
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    return exporter, provider.get_tracer(service_name)


def test_end_to_end_w3c_trace_propagation_and_log_correlation(capsys) -> None:
    """Memverifikasi 3 span (SERVER -> PRODUCER -> CONSUMER) berbagi 1 Trace ID & parent-child valid."""
    order_exporter, test_order_tracer = make_in_memory_tracer("order-service")
    notif_exporter, test_notif_tracer = make_in_memory_tracer("notification-service")

    captured: dict[str, object] = {}

    def fake_publish(order_data: dict, headers: dict) -> None:
        captured["order_data"] = order_data
        captured["headers"] = dict(headers)

    client = order_service.app.test_client()
    api_key = os.environ["ORDER_API_KEY"]

    with (
        patch.object(order_service, "tracer", test_order_tracer),
        patch.object(order_service, "publish_to_rabbitmq", side_effect=fake_publish),
        patch.object(notification_service, "tracer", test_notif_tracer),
    ):
        resp = client.post(
            "/orders",
            headers={"X-API-Key": api_key, "Content-Type": "application/json"},
            json={"order_id": "ORD-1001", "item": "Buku Diktat Scalable", "amount": 150000},
        )
        assert resp.status_code == 202
        resp_json = resp.get_json()
        assert resp_json["order_id"] == "ORD-1001"
        assert "traceparent" in captured["headers"]

        # Simulasikan pesan diteruskan oleh RabbitMQ ke Consumer dengan AMQP headers utuh
        fake_channel = MagicMock()
        fake_method = MagicMock(delivery_tag=42, routing_key="order_notifications")
        fake_props = pika.BasicProperties(headers=captured["headers"], content_type="application/json")
        body = json.dumps(captured["order_data"]).encode("utf-8")

        notification_service.callback(fake_channel, fake_method, fake_props, body)
        fake_channel.basic_ack.assert_called_once_with(delivery_tag=42)
        fake_channel.basic_nack.assert_not_called()

    order_spans = order_exporter.get_finished_spans()
    notif_spans = notif_exporter.get_finished_spans()
    assert len(order_spans) == 2
    assert len(notif_spans) == 1

    pub_span, root_span = order_spans[0], order_spans[1]
    cons_span = notif_spans[0]

    # Verifikasi service.name (mencegah bug unknown_service di Jaeger UI)
    assert root_span.resource.attributes["service.name"] == "order-service"
    assert pub_span.resource.attributes["service.name"] == "order-service"
    assert cons_span.resource.attributes["service.name"] == "notification-service"

    # Verifikasi nama operasi & SpanKind sesuai PDF
    assert root_span.name == "POST /orders" and root_span.kind == SpanKind.SERVER
    assert pub_span.name == "publish_order_created" and pub_span.kind == SpanKind.PRODUCER
    assert cons_span.name == "process_notification" and cons_span.kind == SpanKind.CONSUMER

    # Verifikasi 1 Trace ID tunggal & rantai parent-child utuh
    assert root_span.context.trace_id == pub_span.context.trace_id == cons_span.context.trace_id
    assert pub_span.parent.span_id == root_span.context.span_id
    assert cons_span.parent.span_id == pub_span.context.span_id

    # Verifikasi korelasi structured JSON log Consumer terhadap Trace ID & Span ID
    stdout_lines = [json.loads(line) for line in capsys.readouterr().out.strip().splitlines()]
    consumer_logs = [log for log in stdout_lines if log.get("service") == "notification-service"]
    assert len(consumer_logs) == 1
    assert consumer_logs[0]["level"] == "INFO"
    assert consumer_logs[0]["trace_id"] == f"{cons_span.context.trace_id:032x}"
    assert consumer_logs[0]["span_id"] == f"{cons_span.context.span_id:016x}"
    assert consumer_logs[0]["trace_id"] == resp_json["trace_id"]


def test_consumer_exception_records_error_and_nacks_to_dlq(capsys) -> None:
    """Memverifikasi StatusCode.ERROR, record_exception, log ERROR, dan basic_nack(requeue=False)."""
    notif_exporter, test_notif_tracer = make_in_memory_tracer("notification-service")
    fake_channel = MagicMock()
    fake_method = MagicMock(delivery_tag=99, routing_key="order_notifications")
    fake_props = pika.BasicProperties(
        headers={"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}
    )
    payload = json.dumps(
        {
            "order_id": "ORD-ERR-01",
            "item": "Uji Error",
            "amount": 50000,
            "simulate_error": True,
        }
    ).encode("utf-8")

    with patch.object(notification_service, "tracer", test_notif_tracer):
        notification_service.callback(fake_channel, fake_method, fake_props, payload)

    fake_channel.basic_ack.assert_not_called()
    fake_channel.basic_nack.assert_called_once_with(delivery_tag=99, requeue=False)

    spans = notif_exporter.get_finished_spans()
    assert len(spans) == 1
    span = spans[0]
    assert f"{span.context.trace_id:032x}" == "4bf92f3577b34da6a3ce929d0e0e4736"
    assert span.status.status_code == StatusCode.ERROR
    assert any(ev.name == "exception" for ev in span.events)

    stdout_lines = [json.loads(line) for line in capsys.readouterr().out.strip().splitlines()]
    assert stdout_lines[-1]["level"] == "ERROR"
    assert stdout_lines[-1]["trace_id"] == "4bf92f3577b34da6a3ce929d0e0e4736"


def test_auth_and_input_validation() -> None:
    """Memverifikasi penolakan HTTP 401 tanpa API Key dan HTTP 400 untuk payload tidak valid."""
    client = order_service.app.test_client()
    api_key = os.environ["ORDER_API_KEY"]

    # Tanpa API Key -> 401
    res_unauth = client.post("/orders", json={"order_id": "ORD-1", "item": "A", "amount": 100})
    assert res_unauth.status_code == 401

    # Health check tanpa API Key -> 401; dengan API Key -> 200
    assert client.get("/health").status_code == 401
    assert client.get("/health", headers={"X-API-Key": api_key}).status_code == 200

    # Payload tidak valid -> 400
    res_bad = client.post(
        "/orders",
        headers={"X-API-Key": api_key, "Content-Type": "application/json"},
        json={"order_id": "BAD ID!", "item": "", "amount": -10},
    )
    assert res_bad.status_code == 400

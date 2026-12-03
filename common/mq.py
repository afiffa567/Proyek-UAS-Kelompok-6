"""
Wrapper RabbitMQ (topic exchange) sesuai arsitektur pada proposal (Gambar 2).

Topologi yang dideklarasikan:
  Exchange : etl.finance.topic   (type=topic)
  Queue    : q.extract    <- binding "extract.#"
  Queue    : q.transform  <- binding "transform.#"
  Queue    : q.load       <- binding "load.#"

Mode operasi:
  - LOCAL_MODE=1 (default): memakai `InMemoryBroker`, sebuah simulasi topic
    exchange sederhana di dalam proses Python yang sama. Ini memungkinkan
    seluruh pipeline (Extract -> Transform -> Load) didemonstrasikan dan diuji
    tanpa perlu menyalakan RabbitMQ (mis. saat mengembangkan notebook secara
    lokal/offline, atau saat dijalankan oleh penilai tanpa docker-compose).
  - LOCAL_MODE=0: memakai RabbitMQ sungguhan lewat `pika`, dijalankan via
    docker-compose (lihat docker-compose.yml) -- inilah jalur yang dipakai
    untuk pengujian performa (performance benchmark) pada proposal bagian 2.7.
"""

from __future__ import annotations

import json
import re
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Callable

from . import config


# ---------------------------------------------------------------------------
# Mode produksi: RabbitMQ sungguhan (pika)
# ---------------------------------------------------------------------------

def get_connection():
    """Buka koneksi blocking ke RabbitMQ sesuai konfigurasi di common/config.py."""
    import pika

    credentials = pika.PlainCredentials(config.RABBITMQ_USER, config.RABBITMQ_PASSWORD)
    parameters = pika.ConnectionParameters(
        host=config.RABBITMQ_HOST,
        port=config.RABBITMQ_PORT,
        credentials=credentials,
        heartbeat=30,
    )
    return pika.BlockingConnection(parameters)


def declare_topology(channel) -> None:
    """Deklarasikan exchange + 3 antrean kerja beserta binding-nya (idempotent)."""
    channel.exchange_declare(exchange=config.EXCHANGE_NAME, exchange_type=config.EXCHANGE_TYPE, durable=True)

    for queue_name, binding_key in (
        (config.QUEUE_EXTRACT, config.BINDING_EXTRACT),
        (config.QUEUE_TRANSFORM, config.BINDING_TRANSFORM),
        (config.QUEUE_LOAD, config.BINDING_LOAD),
    ):
        channel.queue_declare(queue=queue_name, durable=True)
        channel.queue_bind(exchange=config.EXCHANGE_NAME, queue=queue_name, routing_key=binding_key)


def publish(channel, routing_key: str, payload: dict) -> None:
    """Publikasikan satu pesan JSON ke exchange topic dengan routing key tertentu."""
    import pika

    channel.basic_publish(
        exchange=config.EXCHANGE_NAME,
        routing_key=routing_key,
        body=json.dumps(payload).encode("utf-8"),
        properties=pika.BasicProperties(content_type="application/json", delivery_mode=2),
    )


def consume(channel, queue_name: str, on_message: Callable[[dict], None], auto_ack: bool = True) -> None:
    """Konsumsi pesan dari sebuah antrean secara blocking, memanggil `on_message(payload)` per pesan."""

    def _callback(ch, method, properties, body):
        payload = json.loads(body.decode("utf-8"))
        on_message(payload)
        if not auto_ack:
            ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_consume(queue=queue_name, on_message_callback=_callback, auto_ack=auto_ack)
    channel.start_consuming()


# ---------------------------------------------------------------------------
# Mode lokal/demo: simulasi topic exchange di dalam memori (tanpa RabbitMQ)
# ---------------------------------------------------------------------------

def _routing_key_matches(binding: str, routing_key: str) -> bool:
    """Implementasi sederhana aturan pencocokan topic exchange AMQP (# dan *)."""
    pattern = "^" + re.escape(binding).replace(r"\#", ".*").replace(r"\*", "[^.]+") + "$"
    return re.match(pattern, routing_key) is not None


@dataclass
class InMemoryBroker:
    """
    Simulasi topic exchange + 3 antrean kerja di dalam proses yang sama.

    Dipakai ketika LOCAL_MODE=1 supaya seluruh alur Extract -> Transform -> Load
    bisa dijalankan dan diuji langsung di dalam satu notebook/proses Python,
    tanpa dependensi RabbitMQ. Perilaku routing (binding key extract.#,
    transform.#, load.#) tetap mengikuti semantik topic exchange yang sama.
    """

    queues: dict[str, list[dict]] = field(default_factory=lambda: defaultdict(list))
    bindings: dict[str, str] = field(
        default_factory=lambda: {
            config.QUEUE_EXTRACT: config.BINDING_EXTRACT,
            config.QUEUE_TRANSFORM: config.BINDING_TRANSFORM,
            config.QUEUE_LOAD: config.BINDING_LOAD,
        }
    )
    published_log: list[tuple[str, dict]] = field(default_factory=list)

    def publish(self, routing_key: str, payload: dict) -> None:
        self.published_log.append((routing_key, payload))
        for queue_name, binding in self.bindings.items():
            if _routing_key_matches(binding, routing_key):
                self.queues[queue_name].append(payload)

    def drain(self, queue_name: str) -> list[dict]:
        """Ambil & kosongkan seluruh pesan yang sedang menunggu di sebuah antrean."""
        messages = self.queues[queue_name]
        self.queues[queue_name] = []
        return messages

"""Servico pipeline-export: mede cada componente e regrava o pipeline.json a
cada 30 segundos, para a pagina /pipeline/.

- Kafka: offsets finais dos quatro topicos e offset confirmado do ch-sink. So
  consulta; nao assina topico nem entra no grupo, entao nao causa rebalance.
- Flink: lista de jobs pela API REST. ClickHouse: ping e ultima gravacao.
- Producer e Jetstream: arquivo de batimento que o producer grava em /data.
- Exportadores: so a data de modificacao do arquivo. O data.json tem posts
  brutos e nunca e aberto aqui.
- Uma sonda que falha vale "nao respondeu"; as outras seguem. Mensagem de erro
  fica no log, nunca no JSON publico.
"""

import json
import logging
import os
import time
from urllib.parse import urlencode
from urllib.request import urlopen

from confluent_kafka import Consumer, TopicPartition

from .pipeline_view import TOPICS, Signals, evaluate, new_counters
from .public_export import _write_atomic

logging.basicConfig(
    level=logging.INFO,
    format='{"ts":"%(asctime)s","level":"%(levelname)s","msg":"%(message)s"}',
)
logger = logging.getLogger("pipeline-export")

HTTP_TIMEOUT_S = 5
KAFKA_TIMEOUT_S = 5
SINK_GROUP = "ch-sink"
# trending olha so a ultima hora: a tabela e ordenada por window_start, entao a
# consulta nao varre os 7 dias
LAST_INSERT_SQL = """
SELECT toUnixTimestamp(greatest(
  (SELECT max(ingested_at) FROM bluesky.volume_minutes
    WHERE window_start > now() - INTERVAL 7 DAY),
  (SELECT max(ingested_at) FROM bluesky.trending_terms
    WHERE window_start > now() - INTERVAL 1 HOUR)
))
"""


def probe(name: str, func, *args, default=None):
    try:
        return func(*args)
    except Exception as exc:  # servico fora do ar e justamente o que se mede
        logger.warning("probe_failed %s: %s", name, exc)
        return default


def http_get(url: str) -> bytes:
    with urlopen(url, timeout=HTTP_TIMEOUT_S) as response:  # noqa: S310 - url interna
        return response.read()


def read_heartbeat(path: str) -> dict:
    with open(path, encoding="utf-8") as handle:
        return json.load(handle)


def flink_jobs(base_url: str) -> dict[str, str]:
    """Estado por nome; entre o job morto e o resubmetido, vale o que roda."""
    jobs: dict[str, str] = {}
    for job in json.loads(http_get(f"{base_url}/jobs/overview"))["jobs"]:
        if jobs.get(job["name"]) != "RUNNING":
            jobs[job["name"]] = job["state"]
    return jobs


def clickhouse_last_insert(base_url: str) -> float | None:
    raw = http_get(f"{base_url}/?{urlencode({'query': LAST_INSERT_SQL})}")
    return float(raw.strip() or 0) or None


def kafka_offsets(consumer) -> tuple[dict[str, int], int | None, int | None]:
    """(offset final por topico, total confirmado pelo ch-sink, fila do ch-sink)."""
    metadata = consumer.list_topics(timeout=KAFKA_TIMEOUT_S)
    ends: dict[str, int] = {}
    sink_parts = []
    bounds = {}
    for name, topic in TOPICS.items():
        if topic not in metadata.topics:
            continue
        total = 0
        for partition in metadata.topics[topic].partitions:
            tp = TopicPartition(topic, partition)
            low, high = consumer.get_watermark_offsets(tp, timeout=KAFKA_TIMEOUT_S)
            total += high
            if name in ("trending", "volume"):
                sink_parts.append(tp)
                bounds[(topic, partition)] = (low, high)
        ends[name] = total
    if not sink_parts:
        return ends, None, None
    position = lag = 0
    for tp in consumer.committed(sink_parts, timeout=KAFKA_TIMEOUT_S):
        low, high = bounds[(tp.topic, tp.partition)]
        # sem commit, o ch-sink comeca do inicio (auto.offset.reset=earliest)
        offset = max(tp.offset, low)
        position += offset
        lag += max(high - offset, 0)
    return ends, position, lag


def collect(consumer, env: dict, counters: dict, now: float) -> Signals:
    signals = Signals()
    signals.heartbeat = probe("heartbeat", read_heartbeat, env["heartbeat"])
    beat = signals.heartbeat or {}
    counters["jetstream"].update(beat.get("received"), beat.get("updated_at") or now)
    counters["producer"].update(beat.get("published"), beat.get("updated_at") or now)

    offsets = probe("kafka", kafka_offsets, consumer)
    signals.kafka_up = offsets is not None
    ends, position, signals.sink_lag = offsets or ({}, None, None)
    for name in TOPICS:
        counters[name].update(ends.get(name), now)
    counters["ch_sink"].update(position, now)

    signals.registry_up = (
        probe("registry", http_get, f"{env['registry']}/subjects") is not None
    )
    signals.jobs = probe("flink", flink_jobs, env["flink"])
    signals.clickhouse_up = (
        probe("clickhouse", http_get, f"{env['clickhouse']}/ping") is not None
    )
    if signals.clickhouse_up:
        signals.last_insert = probe(
            "last_insert", clickhouse_last_insert, env["clickhouse"]
        )
    for name, path in env["files"].items():
        written = probe(name, os.path.getmtime, path)
        if written is not None:
            signals.files[name] = written
    return signals


def load_env() -> dict:
    get = os.environ.get
    public = get("PUBLIC_DIR", "/public")
    return {
        "bootstrap": get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        "registry": get("SCHEMA_REGISTRY_URL", "http://schema-registry:8081"),
        "flink": get("FLINK_URL", "http://flink-jobmanager:8081"),
        "clickhouse": get("CLICKHOUSE_URL", "http://clickhouse:8123"),
        "heartbeat": get("HEARTBEAT_PATH", "/data/producer.json"),
        "output": get("PIPELINE_OUTPUT", "/public/pipeline.json"),
        "interval": float(get("PIPELINE_INTERVAL_S", "30")),
        "files": {
            "public_export": f"{public}/public.json",
            "flink_export": f"{public}/flink.json",
            "ch_export": f"{public}/historico.json",
            "dashboard_export": f"{get('PRIVATE_DIR', '/private')}/data.json",
        },
    }


def main() -> None:
    env = load_env()
    consumer = Consumer(
        {
            "bootstrap.servers": env["bootstrap"],
            "group.id": SINK_GROUP,  # para ler o offset confirmado; nunca assina
            "enable.auto.commit": False,
        }
    )
    counters = new_counters()
    logger.info("pipeline_export_started")
    while True:
        started = time.monotonic()
        try:
            signals = collect(consumer, env, counters, time.time())
            _write_atomic(evaluate(signals, counters, time.time()), env["output"])
        except Exception as exc:
            logger.error("pipeline_export_cycle_failed: %s", exc)
        time.sleep(max(env["interval"] - (time.monotonic() - started), 5.0))


if __name__ == "__main__":
    main()

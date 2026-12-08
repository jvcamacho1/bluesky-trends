"""Estado de cada componente do pipeline, para a pagina /pipeline/.

Funcao pura: recebe os sinais que o pipeline_export mediu e devolve o
pipeline.json. Cada componente tem um sinal proprio; o estado dos que ficam
depois dele sai do grafo.

Estados:
  ok       funcionando
  partial  funcionando, mas uma das entradas parou
  stale    sem dado novo: de pe, esperando algo que parou antes
  down     parado
  unknown  sem como saber agora (coletor acabou de subir, por exemplo)
"""

from collections import deque
from dataclasses import dataclass, field
from datetime import UTC, datetime

POSTS_TOPIC = "bluesky.posts.pt.v1"
DLQ_TOPIC = "bluesky.posts.pt.dlq.v1"
TRENDING_TOPIC = "bluesky.trending.v1"
VOLUME_TOPIC = "bluesky.volume.v1"

TOPICS = {
    "posts": POSTS_TOPIC,
    "dlq": DLQ_TOPIC,
    "trending": TRENDING_TOPIC,
    "volume": VOLUME_TOPIC,
}
# nomes que o flink/submit.sh da aos jobs
JOBS = {
    "job_hashtags": "bluesky-03_jobs",
    "job_terms": "bluesky-05_terms",
    "job_volume": "bluesky-04_volume",
}

HEARTBEAT_MAX_S = 60
JETSTREAM_MAX_S = 60
# o Flink fecha janela a cada minuto, com watermark de 2 min
TOPIC_MAX_S = {"posts": 180, "trending": 300, "volume": 300}
SINK_MAX_S = 300
# o volume tem uma mensagem por minuto: com uma leitura a cada 30 s, o ritmo
# entre duas leituras pularia entre 0 e 2
RATE_WINDOW_S = 130
# tres ciclos de cada exportador
FILE_MAX_S = {
    "public_export": 180,
    "flink_export": 120,
    "ch_export": 180,
    "dashboard_export": 900,
}

# entradas de cada componente, em ordem: quem vem antes ja foi avaliado.
# O Schema Registry fica fora: so e consultado na subida do producer e dos
# consumidores, e a queda dele nao para quem ja esta rodando.
INPUTS: dict[str, tuple[str, ...]] = {
    "jetstream": (),
    "schema_registry": (),
    "producer": ("jetstream",),
    "dlq": (),
    "posts": ("producer",),
    "job_hashtags": ("posts",),
    "job_terms": ("posts",),
    "job_volume": ("posts",),
    "public_export": ("posts",),
    "dashboard_export": ("posts",),
    "trending": ("job_hashtags", "job_terms"),
    "volume": ("job_volume",),
    "flink_export": ("trending", "volume"),
    "ch_sink": ("trending", "volume"),
    "clickhouse": ("ch_sink",),
    "ch_export": ("clickhouse",),
    "page_home": ("public_export",),
    "page_internal": ("dashboard_export",),
    "page_flink": ("flink_export",),
    "page_history": ("ch_export",),
}


class Counter:
    """Contador que so cresce (offset, total de frames): ritmo e ultimo avanco."""

    def __init__(self) -> None:
        self.samples: deque[tuple[float, int]] = deque()
        self.since: float | None = None
        self.last_advance: float | None = None
        self.per_min: float | None = None

    def update(self, value: int | None, now: float) -> None:
        if value is None:  # sem leitura neste ciclo
            self.per_min = None
            return
        if self.since is None:
            self.since = now
        if self.samples:
            before_at, before = self.samples[-1]
            if now <= before_at:  # mesma leitura de antes
                return
            if value < before:  # contador reiniciou: nao e ritmo negativo
                self.samples.clear()
            elif value > before:
                self.last_advance = now
        self.samples.append((now, value))
        while now - self.samples[0][0] > RATE_WINDOW_S:
            self.samples.popleft()
        first_at, first = self.samples[0]
        elapsed = now - first_at
        self.per_min = round((value - first) * 60 / elapsed, 1) if elapsed else None

    def state(self, now: float, max_s: float) -> str:
        if self.since is None:
            return "unknown"
        if now - (self.last_advance or self.since) > max_s:
            return "stale"
        return "ok" if self.last_advance else "unknown"


@dataclass
class Signals:
    """O que o coletor mediu num ciclo. None quer dizer que nao respondeu."""

    heartbeat: dict | None = None
    kafka_up: bool = False
    registry_up: bool = False
    jobs: dict[str, str] | None = None
    clickhouse_up: bool = False
    last_insert: float | None = None
    sink_lag: int | None = None
    files: dict[str, float] = field(default_factory=dict)


def _iso(moment: float | None) -> str | None:
    if moment is None:
        return None
    return datetime.fromtimestamp(moment, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _flows(state: str) -> bool:
    return state not in ("down", "stale")


def _own_state(
    name: str, s: Signals, counters: dict[str, Counter], seen: dict, now: float
) -> str:
    """Estado pelo sinal do proprio componente, sem olhar a corrente toda."""
    beat = s.heartbeat or {}
    alive = now - (beat.get("updated_at") or 0) <= HEARTBEAT_MAX_S
    if name == "producer":
        return "ok" if alive else "down"
    if name == "jetstream":
        if not alive:
            return "unknown"  # quem escuta o Jetstream e o producer
        last = beat.get("last_frame_at")
        if last is None and not s.registry_up:
            return "unknown"  # o producer so conecta depois de registrar o schema
        if now - (last or beat.get("started_at") or now) > JETSTREAM_MAX_S:
            return "down"
        return "ok" if last else "unknown"
    if name == "schema_registry":
        return "ok" if s.registry_up else "down"
    if name in TOPICS:
        if not s.kafka_up:
            return "down"
        if name == "dlq":
            return "ok"  # vazio e o normal
        return counters[name].state(now, TOPIC_MAX_S[name])
    if name in JOBS:
        if s.jobs is None:
            return "down"
        if s.jobs.get(JOBS[name]) == "RUNNING":
            return "ok"
        # com o Kafka fora, o job fica reiniciando: a causa esta antes dele
        return "down" if s.kafka_up else "stale"
    if name == "ch_sink":
        if not s.clickhouse_up:
            return "stale"
        if s.last_insert is not None and now - s.last_insert <= SINK_MAX_S:
            return "ok"
        # so e culpa dele se ha janela chegando; topico ainda sem medicao nao prova
        feeding = {seen[i] for i in INPUTS[name]}
        if feeding & {"ok", "partial"}:
            return "down"
        return "unknown" if "unknown" in feeding else "stale"
    if name == "clickhouse":
        return "ok" if s.clickhouse_up else "down"
    if name in FILE_MAX_S:
        written = s.files.get(name)
        if written is not None and now - written <= FILE_MAX_S[name]:
            return "ok"
        blocked = any(seen[i] == "down" for i in INPUTS[name])
        return "stale" if blocked else "down"
    return "ok"  # paginas: arquivo estatico, o estado vem de quem grava


def evaluate(signals: Signals, counters: dict[str, Counter], now: float) -> dict:
    seen: dict[str, str] = {}
    for name, inputs in INPUTS.items():
        state = _own_state(name, signals, counters, seen, now)
        if state == "ok" and inputs:
            flowing = [_flows(seen[i]) for i in inputs]
            if not any(flowing):
                state = "stale"
            elif not all(flowing) or any(seen[i] == "partial" for i in inputs):
                state = "partial"
        seen[name] = state

    beat = signals.heartbeat or {}
    last = {name: counters[name].last_advance for name in TOPICS}
    last |= {
        "jetstream": beat.get("last_frame_at"),
        "producer": counters["producer"].last_advance,
        "ch_sink": signals.last_insert,
        "clickhouse": signals.last_insert,
    }
    for name in FILE_MAX_S:
        last[name] = signals.files.get(name)
    for name, inputs in INPUTS.items():
        if name.startswith("page_"):
            last[name] = last[inputs[0]]

    nodes = {
        name: {
            "state": state,
            "last": _iso(last.get(name)),
            "per_min": counters[name].per_min
            if name in counters and state in ("ok", "partial")
            else None,
        }
        for name, state in seen.items()
    }
    nodes["ch_sink"]["lag"] = signals.sink_lag
    return {"generated_at": _iso(now), "nodes": nodes}


def new_counters() -> dict[str, Counter]:
    return {name: Counter() for name in (*TOPICS, "jetstream", "producer", "ch_sink")}

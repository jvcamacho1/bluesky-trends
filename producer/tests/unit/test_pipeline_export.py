import json
from types import SimpleNamespace

from producer import pipeline_export as export
from producer.heartbeat import Heartbeat
from producer.main import Stats
from producer.pipeline_view import TOPICS, evaluate, new_counters


class FakeConsumer:
    """So os metodos de consulta: assinar topico aqui quebraria o teste."""

    def list_topics(self, timeout):
        return SimpleNamespace(
            topics={
                t: SimpleNamespace(partitions={0: 0, 1: 1}) for t in TOPICS.values()
            }
        )

    def get_watermark_offsets(self, tp, timeout):
        return (10, 100)

    def committed(self, parts, timeout):
        for tp in parts:
            tp.offset = 90 if tp.partition == 0 else -1001  # -1001: sem commit
        return parts


def test_offsets_e_fila_do_sink():
    ends, position, lag = export.kafka_offsets(FakeConsumer())
    assert ends == dict.fromkeys(TOPICS, 200)
    assert position == 2 * (90 + 10)
    assert lag == 2 * (10 + 90)


def test_job_resubmetido_vale_mais_que_o_morto(monkeypatch):
    jobs = [
        {"name": "a", "state": "RUNNING"},
        {"name": "a", "state": "FAILED"},
        {"name": "b", "state": "FAILED"},
        {"name": "b", "state": "RUNNING"},
    ]
    monkeypatch.setattr(
        export, "http_get", lambda url: json.dumps({"jobs": jobs}).encode()
    )
    assert export.flink_jobs("http://flink") == {"a": "RUNNING", "b": "RUNNING"}


def test_tudo_fora_do_ar_ainda_gera_json_sem_vazar_erro(monkeypatch, tmp_path):
    def broken(*args, **kwargs):
        raise OSError("segredo-interno:9092")

    monkeypatch.setattr(export, "http_get", broken)
    env = export.load_env() | {
        "heartbeat": str(tmp_path / "nao-existe.json"),
        "files": {"public_export": str(tmp_path / "public.json")},
    }
    counters = new_counters()
    signals = export.collect(SimpleNamespace(list_topics=broken), env, counters, 1000.0)
    text = json.dumps(evaluate(signals, counters, 1000.0))
    assert "segredo" not in text
    assert json.loads(text)["nodes"]["posts"]["state"] == "down"


def test_batimento_grava_so_contadores_e_respeita_o_intervalo(tmp_path):
    now = [100.0]
    path = tmp_path / "producer.json"
    heartbeat = Heartbeat(str(path), every_s=10, clock=lambda: now[0])
    stats = Stats()
    assert heartbeat.beat(stats)
    assert json.loads(path.read_text())["last_frame_at"] is None
    now[0] = 105.0
    heartbeat.frame()
    assert not heartbeat.beat(stats)
    now[0] = 111.0
    stats.received = 7
    assert heartbeat.beat(stats)
    saved = json.loads(path.read_text())
    assert saved == {
        "updated_at": 111.0,
        "started_at": 100.0,
        "last_frame_at": 105.0,
        "received": 7,
        "published": 0,
    }


def test_batimento_com_falha_de_disco_nao_derruba_o_producer(tmp_path):
    blocker = tmp_path / "arquivo"
    blocker.write_text("x")
    assert not Heartbeat(str(blocker / "producer.json")).beat(Stats())
    assert not Heartbeat("").beat(Stats())

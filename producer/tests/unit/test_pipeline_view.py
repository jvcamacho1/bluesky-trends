"""Regras de estado da pagina /pipeline/: quem parou e quem so esta esperando."""

import pytest

from producer.pipeline_view import (
    INPUTS,
    JOBS,
    Counter,
    Signals,
    evaluate,
    new_counters,
)

NOW = 1_800_000_000.0


def healthy() -> Signals:
    return Signals(
        heartbeat={
            "updated_at": NOW - 5,
            "started_at": NOW - 9000,
            "last_frame_at": NOW - 5,
            "received": 1000,
            "published": 100,
        },
        kafka_up=True,
        registry_up=True,
        jobs=dict.fromkeys(JOBS.values(), "RUNNING"),
        clickhouse_up=True,
        last_insert=NOW - 20,
        sink_lag=3,
        files={
            "public_export": NOW - 30,
            "flink_export": NOW - 10,
            "ch_export": NOW - 40,
            "dashboard_export": NOW - 200,
        },
    )


def moving() -> dict:
    counters = new_counters()
    for counter in counters.values():
        counter.update(100, NOW - 30)
        counter.update(150, NOW)
    return counters


def stop(counter: Counter) -> None:
    counter.last_advance = NOW - 3600


def states(signals, counters=None) -> dict:
    result = evaluate(signals, counters or moving(), NOW)
    return {name: node["state"] for name, node in result["nodes"].items()}


def bad(found: dict) -> dict:
    return {name: state for name, state in found.items() if state != "ok"}


def test_tudo_funcionando():
    assert bad(states(healthy())) == {}


def test_grafo_esta_em_ordem_topologica():
    seen = set()
    for name, inputs in INPUTS.items():
        assert set(inputs) <= seen, name
        seen.add(name)


def test_producer_caido_nao_acusa_o_jetstream():
    signals, counters = healthy(), moving()
    signals.heartbeat["updated_at"] = NOW - 300
    for name in ("posts", "trending", "volume"):
        stop(counters[name])
    found = states(signals, counters)
    assert found["producer"] == "down"
    assert found["jetstream"] == "unknown"
    assert found["posts"] == found["page_home"] == found["page_history"] == "stale"
    assert "down" not in {s for n, s in found.items() if n != "producer"}


def test_jetstream_mudo_com_producer_vivo():
    signals = healthy()
    signals.heartbeat["last_frame_at"] = NOW - 300
    found = states(signals)
    assert found["jetstream"] == "down"
    assert found["producer"] == "stale"


def test_producer_que_nunca_conectou_acusa_o_jetstream():
    signals = healthy()
    signals.heartbeat["last_frame_at"] = None
    assert states(signals)["jetstream"] == "down"
    signals.heartbeat["started_at"] = NOW - 10
    assert states(signals)["jetstream"] == "unknown"


def test_sem_batimento_o_producer_aparece_parado():
    signals = healthy()
    signals.heartbeat = None
    assert states(signals)["producer"] == "down"


def test_kafka_fora_derruba_os_quatro_topicos_e_o_resto_espera():
    signals = healthy()
    signals.kafka_up = False
    signals.jobs = dict.fromkeys(JOBS.values(), "RESTARTING")
    signals.files = {}
    signals.last_insert = NOW - 4000
    found = states(signals)
    down = {name for name, state in found.items() if state == "down"}
    assert down == {"posts", "dlq", "trending", "volume"} | {"ch_export"}
    assert found["job_terms"] == found["ch_sink"] == found["public_export"] == "stale"


def test_um_job_parado_deixa_o_dado_parcial():
    signals = healthy()
    signals.jobs[JOBS["job_hashtags"]] = "FAILED"
    assert bad(states(signals)) == {
        "job_hashtags": "down",
        "trending": "partial",
        "flink_export": "partial",
        "ch_sink": "partial",
        "clickhouse": "partial",
        "ch_export": "partial",
        "page_flink": "partial",
        "page_history": "partial",
    }


def test_jobmanager_fora_para_os_tres_jobs():
    signals = healthy()
    signals.jobs = None
    found = states(signals)
    assert {found[name] for name in JOBS} == {"down"}
    assert found["page_home"] == "ok"


def test_ch_sink_travado_so_afeta_o_historico():
    # o caso de 18/11/2026: processo vivo, Kafka cheio, nada gravado
    signals = healthy()
    signals.last_insert = NOW - 4 * 86400
    assert bad(states(signals)) == {
        "ch_sink": "down",
        "clickhouse": "stale",
        "ch_export": "stale",
        "page_history": "stale",
    }


def test_stack_recem_criada_nao_acusa_o_sink():
    signals, counters = healthy(), new_counters()
    signals.last_insert = None
    for counter in counters.values():
        counter.update(0, NOW)
    assert states(signals, counters)["ch_sink"] == "unknown"


def test_clickhouse_fora_nao_acusa_o_sink_nem_o_exportador():
    signals = healthy()
    signals.clickhouse_up = False
    signals.last_insert = None
    signals.files["ch_export"] = NOW - 5000
    assert bad(states(signals)) == {
        "ch_sink": "stale",
        "clickhouse": "down",
        "ch_export": "stale",
        "page_history": "stale",
    }


def test_schema_registry_fora_nao_propaga():
    signals = healthy()
    signals.registry_up = False
    assert bad(states(signals)) == {"schema_registry": "down"}


@pytest.mark.parametrize(
    ("exporter", "page"),
    [
        ("public_export", "page_home"),
        ("flink_export", "page_flink"),
        ("ch_export", "page_history"),
        ("dashboard_export", "page_internal"),
    ],
)
def test_arquivo_velho_acusa_so_o_exportador(exporter, page):
    signals = healthy()
    signals.files[exporter] = NOW - 5000
    assert bad(states(signals)) == {exporter: "down", page: "stale"}


def test_coletor_recem_iniciado_nao_inventa_estado_do_topico():
    counters = new_counters()
    for counter in counters.values():
        counter.update(100, NOW)
    found = states(healthy(), counters)
    assert found["posts"] == found["trending"] == "unknown"
    assert found["page_home"] == "ok"


def test_contador_mede_ritmo_e_ignora_reinicio():
    counter = Counter()
    counter.update(100, 0)
    assert counter.per_min is None
    counter.update(140, 30)
    assert counter.per_min == 80
    counter.update(5, 60)
    assert counter.per_min is None
    assert counter.last_advance == 30
    counter.update(None, 90)
    assert counter.per_min is None
    counter.update(35, 120)
    assert counter.per_min == 30


def test_ritmo_de_uma_mensagem_por_minuto_nao_oscila():
    counter = Counter()
    rates = []
    for step in range(12):
        counter.update(step // 2, step * 30)
        rates.append(counter.per_min)
    assert rates[4:] == [1.0] * 8


def test_ritmo_some_quando_o_componente_para():
    signals = healthy()
    signals.heartbeat["updated_at"] = NOW - 300
    nodes = evaluate(signals, moving(), NOW)["nodes"]
    assert nodes["producer"]["per_min"] is None
    assert nodes["jetstream"]["per_min"] is None  # sem medicao, sem ritmo
    assert nodes["posts"]["last"] is not None

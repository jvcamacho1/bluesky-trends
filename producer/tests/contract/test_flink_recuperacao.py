"""Job do Flink que falha precisa voltar sozinho.

Em 08/12/2026 uma pausa do taskmanager encerrou os tres jobs: sem checkpoint, o
Flink usa NoRestartBackoffTimeStrategy quando nada e configurado.
"""

from pathlib import Path

import pytest
import yaml

pytestmark = pytest.mark.contract

ROOT = Path(__file__).resolve().parents[3]


def _properties(service: str) -> dict:
    compose = yaml.safe_load((ROOT / "docker-compose.flink.yml").read_text("utf-8"))
    return yaml.safe_load(
        compose["services"][service]["environment"]["FLINK_PROPERTIES"]
    )


def test_jobmanager_reinicia_job_que_falha_sem_limite_de_tentativas():
    props = _properties("flink-jobmanager")
    assert props["restart-strategy.type"] == "exponential-delay"
    # com limite, o job voltaria a morrer de vez numa falha mais longa
    key = "restart-strategy.exponential-delay.attempts-before-reset-backoff"
    assert key not in props


def test_os_dois_lados_toleram_a_mesma_pausa():
    # o timeout vale para cada lado: se um so tolera, o outro desconecta
    timeouts = {
        _properties(name)["heartbeat.timeout"]
        for name in ("flink-jobmanager", "flink-taskmanager")
    }
    assert len(timeouts) == 1
    assert timeouts.pop() >= 120_000

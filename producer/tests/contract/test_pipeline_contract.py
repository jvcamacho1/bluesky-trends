"""Contrato da pagina /pipeline/: JSON, Compose, nginx, deploy e HTML."""

import json
import re
from pathlib import Path

import pytest
import yaml

from producer.pipeline_view import INPUTS, JOBS, Signals, evaluate, new_counters

pytestmark = pytest.mark.contract

ROOT = Path(__file__).resolve().parents[3]
HTML = (ROOT / "docs" / "pipeline.html").read_text(encoding="utf-8")


def test_json_so_tem_estado_horario_e_contagem():
    payload = json.loads(json.dumps(evaluate(Signals(), new_counters(), 1_800_000_000)))
    assert set(payload) == {"generated_at", "nodes"}
    assert set(payload["nodes"]) == set(INPUTS)
    for name, node in payload["nodes"].items():
        extra = {"lag"} if name == "ch_sink" else set()
        assert set(node) == {"state", "last", "per_min"} | extra
        assert node["state"] in {"ok", "partial", "stale", "down", "unknown"}


def test_nomes_dos_jobs_batem_com_os_arquivos_sql():
    files = {f"bluesky-{p.stem}" for p in (ROOT / "flink" / "sql").glob("*.sql")}
    assert set(JOBS.values()) <= files


def test_servico_no_compose_so_le_e_nao_abre_porta():
    services = yaml.safe_load((ROOT / "docker-compose.yml").read_text("utf-8"))[
        "services"
    ]
    service = services["pipeline-export"]
    assert "ports" not in service
    assert "depends_on" not in service
    assert "./private:/private:ro" in service["volumes"]
    assert "./data:/data:ro" in service["volumes"]
    heartbeat = services["producer"]["environment"]["HEARTBEAT_PATH"]
    assert service["environment"]["HEARTBEAT_PATH"] == heartbeat


def test_coletor_nao_assina_topico_nem_abre_o_data_json():
    source = (ROOT / "producer/src/producer/pipeline_export.py").read_text("utf-8")
    for call in (".subscribe(", ".assign(", ".poll(", ".consume(", ".commit("):
        assert call not in source
    assert source.count("open(") == 2  # urlopen e o batimento


def test_nginx_e_deploy_publicam_a_pagina_sem_senha():
    conf = (ROOT / "deploy" / "nginx-bluesky-trends.conf").read_text("utf-8")
    for path, cache in (
        ("/pipeline/", "max-age=300"),
        ("/pipeline.json", "max-age=30"),
    ):
        block = re.search(
            r"location = " + re.escape(path) + r" \{(.*?)\n    \}", conf, re.S
        )
        assert block, path
        assert cache in block.group(1)
        assert "auth_basic" not in block.group(1)
    assert "public/pipeline/index.html" in (ROOT / "deploy/deploy.sh").read_text(
        "utf-8"
    )


def test_pagina_segue_as_regras_das_outras():
    for banned in ("innerHTML", "outerHTML", "insertAdjacentHTML", "document.write"):
        assert banned not in HTML
    assert not re.search(r"<script[^>]+src=", HTML)
    assert '"/pipeline.json"' in HTML
    assert "--accent: #1185fe" in HTML


def test_pagina_desenha_todos_os_componentes_e_so_eles():
    assert set(re.findall(r'data-id="(\w+)"', HTML)) == set(INPUTS)
    drawn = set(re.findall(r'\["(\w+)", "(\w+)", (?:"\w+"|null)', HTML))
    assert {(a, b) for b, inputs in INPUTS.items() for a in inputs} <= drawn


def test_todas_as_paginas_tem_a_aba_do_pipeline():
    for name in ("public.html", "flink.html", "historico.html", "pipeline.html"):
        html = (ROOT / "docs" / name).read_text(encoding="utf-8")
        assert '<a href="/pipeline/"' in html, name

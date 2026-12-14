"""Tests de punta a punta: cuarentena, ids retenidos, idempotencia, umbral y archivo real."""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

from conftest import REAL_INPUT, make_txn
from txn_pipeline.cli import EXIT_DATA_QUALITY, EXIT_INPUT_NOT_FOUND, EXIT_OK, main
from txn_pipeline.pipeline import OUTPUT_FILE, QUARANTINE_FILE, REPORT_FILE, PipelineConfig, run
from txn_pipeline.quality import DataQualityError
from txn_pipeline.sink import sha256_file


def config(tmp_path: Path, input_path: Path, max_reject_ratio: float = 0.5) -> PipelineConfig:
    return PipelineConfig(
        input_path=input_path,
        output_dir=tmp_path / "out",
        quarantine_dir=tmp_path / "quarantine",
        max_reject_ratio=max_reject_ratio,
    )


def test_lineas_invalidas_van_a_cuarentena_sin_datos_personales(tmp_path, write_jsonl):
    path = write_jsonl(
        [
            make_txn(id="ok-1"),
            "{esto no es json",
            make_txn(id="bad-bin", bin="45A", card_holder="Nombre Secreto"),
            "",
            make_txn(id="ok-2", amount=5),
        ]
    )
    report = run(config(tmp_path, path))

    rejected = [
        json.loads(line)
        for line in (tmp_path / "quarantine" / QUARANTINE_FILE).read_text("utf-8").splitlines()
    ]
    assert [r["line_number"] for r in rejected] == [2, 3]
    assert rejected[0]["errors"][0]["type"] == "json_invalid"
    assert rejected[1]["errors"][0]["loc"] == "payment_method_type.extra.bin"
    assert "Nombre Secreto" not in json.dumps(rejected)
    assert "45A" not in json.dumps(rejected)
    # El id y el updated_at sí se rescatan (no son datos personales); de un JSON roto, no.
    assert (rejected[0]["id"], rejected[0]["updated_at"]) == (None, None)
    assert (rejected[1]["id"], rejected[1]["updated_at"]) == ("bad-bin", "2024-07-03 16:12:37")

    assert report["input"]["blank_lines"] == 1
    assert report["validation"]["rejected_records"] == 2
    assert report["processing"]["approved_amount_cents"] == 100_005
    assert report["held"]["ids"] == []


def test_version_mas_reciente_en_cuarentena_retiene_el_id(tmp_path, write_jsonl):
    """Caso de la auditoría M4: un VOIDED posterior inválido no deja sumar al APPROVED viejo."""
    path = write_jsonl(
        [
            make_txn(id="a", status="APPROVED", amount=100_000, updated_at="2024-07-03 16:13:29"),
            make_txn(id="b", status="APPROVED", amount=7_000, updated_at="2024-07-03 16:14:00"),
            make_txn(id="a", status="VOIDED", bin="45A", updated_at="2024-07-03 18:00:00"),
        ]
    )
    report = run(config(tmp_path, path, max_reject_ratio=0.9))

    out = pl.read_parquet(tmp_path / "out" / OUTPUT_FILE)
    assert out["monto_total_aprobado_cents"].to_list() == [7_000]
    assert report["held"]["ids"] == ["a"]
    assert report["held"]["approved_amount_cents"] == 100_000
    assert report["processing"]["approved_transactions"] == 1
    assert any("ids excluidos" in w for w in report["warnings"])


def test_version_vieja_en_cuarentena_no_retiene_el_id(tmp_path, write_jsonl):
    path = write_jsonl(
        [
            make_txn(id="a", status="PENDING", bin="45A", updated_at="2024-07-03 16:12:40"),
            make_txn(id="a", status="APPROVED", amount=100_000, updated_at="2024-07-03 16:13:29"),
        ]
    )
    report = run(config(tmp_path, path, max_reject_ratio=0.9))
    assert report["held"]["ids"] == []
    assert report["processing"]["approved_amount_cents"] == 100_000


def test_version_rechazada_sin_fecha_legible_retiene_el_id(tmp_path, write_jsonl):
    path = write_jsonl(
        [
            make_txn(id="a", status="APPROVED", updated_at="2024-07-03 16:13:29"),
            make_txn(id="a", status="VOIDED", updated_at="ayer en la tarde"),
            make_txn(id="b", amount=7_000),
            make_txn(id="c", amount=3_000),
        ]
    )
    report = run(config(tmp_path, path, max_reject_ratio=0.9))
    assert report["held"]["ids"] == ["a"]
    assert report["processing"]["approved_amount_cents"] == 10_000


def test_json_roto_no_retiene_ningun_id(tmp_path, write_jsonl):
    path = write_jsonl([make_txn(id="a"), '{"id": "a", "status": "VOIDED"'])
    report = run(config(tmp_path, path, max_reject_ratio=0.9))
    assert report["held"]["ids"] == []
    assert report["processing"]["approved_transactions"] == 1


def test_versiones_retenidas_cuentan_para_el_umbral(tmp_path, write_jsonl):
    # 1 línea rechazada (10 %) retiene 3 versiones válidas de "a": se excluye el 40 %.
    lines = [make_txn(id="a", updated_at=f"2024-07-03 16:0{i}:00") for i in range(3)]
    lines += [make_txn(id=f"otro-{i}") for i in range(6)]
    lines.append(make_txn(id="a", bin="45A", updated_at="2024-07-03 17:00:00"))
    cfg = config(tmp_path, write_jsonl(lines), max_reject_ratio=0.20)
    with pytest.raises(DataQualityError, match=r"Tasa de exclusion 40\.00%"):
        run(cfg)


def test_duplicados_no_inflan_el_monto(tmp_path, write_jsonl):
    path = write_jsonl(
        [
            make_txn(id="a", status="PENDING", updated_at="2024-07-03 16:12:40"),
            make_txn(id="a", status="APPROVED", updated_at="2024-07-03 16:13:29"),
            make_txn(id="a", status="APPROVED", updated_at="2024-07-03 16:13:29"),  # reintento
        ]
    )
    report = run(config(tmp_path, path))
    assert report["processing"]["duplicates_removed"] == 2
    out = pl.read_parquet(tmp_path / "out" / OUTPUT_FILE)
    assert out["cantidad_aprobadas"].to_list() == [1]
    assert out["monto_total_aprobado_cents"].to_list() == [100_000]


def test_ejecutar_dos_veces_produce_los_mismos_bytes(tmp_path, write_jsonl):
    path = write_jsonl(
        [make_txn(id=f"t{i}", bin=f"45066{i % 3}", amount=1000 + i) for i in range(50)]
    )
    cfg = config(tmp_path, path)
    files = [OUTPUT_FILE, REPORT_FILE]

    run(cfg)
    first = {f: sha256_file(cfg.output_dir / f) for f in files}
    run(cfg)
    second = {f: sha256_file(cfg.output_dir / f) for f in files}

    assert first == second


def test_cuarentena_se_limpia_entre_ejecuciones(tmp_path, write_jsonl):
    cfg = config(tmp_path, write_jsonl([make_txn(id="a"), "{roto"], name="v1.jsonl"))
    run(cfg)
    assert (cfg.quarantine_dir / QUARANTINE_FILE).read_text("utf-8") != ""

    fixed = config(tmp_path, write_jsonl([make_txn(id="a")], name="v2.jsonl"))
    run(fixed)
    assert (cfg.quarantine_dir / QUARANTINE_FILE).read_text("utf-8") == ""


def test_tasa_de_rechazo_alta_detiene_la_ejecucion_sin_publicar(tmp_path, write_jsonl):
    path = write_jsonl([make_txn(id="a"), "{roto", "{roto"])
    cfg = config(tmp_path, path, max_reject_ratio=0.10)
    with pytest.raises(DataQualityError, match="Tasa de exclusion"):
        run(cfg)
    assert not (cfg.output_dir / OUTPUT_FILE).exists()
    # La cuarentena sí queda escrita, para poder diagnosticar.
    assert len((cfg.quarantine_dir / QUARANTINE_FILE).read_text("utf-8").splitlines()) == 2


def test_falla_no_deja_temporales_ni_borra_la_salida_anterior(tmp_path, write_jsonl):
    cfg = config(tmp_path, write_jsonl([make_txn(id="a")]))
    run(cfg)
    previous = sha256_file(cfg.output_dir / OUTPUT_FILE)

    bad = config(tmp_path, write_jsonl(["{roto"], name="bad.jsonl"), max_reject_ratio=0.0)
    with pytest.raises(DataQualityError):
        run(bad)

    assert sha256_file(cfg.output_dir / OUTPUT_FILE) == previous
    assert not list(cfg.output_dir.glob("*.tmp"))


def test_cli_codigos_de_salida(tmp_path, write_jsonl):
    ok = write_jsonl([make_txn()], name="ok.jsonl")
    bad = write_jsonl(["{roto"], name="bad.jsonl")
    common = ["--output-dir", str(tmp_path / "o"), "--quarantine-dir", str(tmp_path / "q")]

    assert main(["--input", str(ok), *common]) == EXIT_OK
    assert main(["--input", str(bad), *common]) == EXIT_DATA_QUALITY
    assert main(["--input", str(tmp_path / "no-existe.jsonl"), *common]) == EXIT_INPUT_NOT_FOUND


@pytest.mark.skipif(not REAL_INPUT.exists(), reason="archivo real no disponible")
def test_archivo_real_cuadra_contra_un_calculo_independiente(tmp_path):
    """Recalcula el agregado con json + dict (sin Polars ni Pydantic) y compara."""
    expected: dict[tuple[str, str], list[int]] = {}
    with REAL_INPUT.open(encoding="utf-8") as handle:
        for line in handle:
            r = json.loads(line)
            if r["status"] == "APPROVED":
                key = (r["payment_method_type"]["extra"]["bin"], r["created_at"][:10])
                acc = expected.setdefault(key, [0, 0])
                acc[0] += 1
                acc[1] += r["amount_in_cents"]

    run(config(tmp_path, REAL_INPUT, max_reject_ratio=0.01))
    out = pl.read_parquet(tmp_path / "out" / OUTPUT_FILE)
    got = {
        (b, d.isoformat()): [c, m]
        for b, d, c, m in out.select(
            "bin", "dia", "cantidad_aprobadas", "monto_total_aprobado_cents"
        ).iter_rows()
    }
    assert got == expected


@pytest.mark.skipif(not REAL_INPUT.exists(), reason="archivo real no disponible")
def test_salida_versionada_coincide_con_una_ejecucion_nueva(tmp_path):
    """El Parquet entregado en el repo es exactamente el que produce el código."""
    committed = REAL_INPUT.parents[1] / "output" / OUTPUT_FILE
    if not committed.exists():
        pytest.skip("aún no se ha generado data/output")
    run(config(tmp_path, REAL_INPUT, max_reject_ratio=0.01))
    fresh = pl.read_parquet(tmp_path / "out" / OUTPUT_FILE)
    assert fresh.equals(pl.read_parquet(committed))

"""Orquestación: leer -> validar -> deduplicar -> filtrar -> agregar -> verificar -> publicar."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from txn_pipeline import __version__
from txn_pipeline.ingest import read_transactions
from txn_pipeline.quality import DataQualityError, assert_quality
from txn_pipeline.sink import sha256_file, write_json, write_jsonl, write_parquet
from txn_pipeline.transform import aggregate_by_bin_day, approved, deduplicate, split_ambiguous

log = logging.getLogger(__name__)

OUTPUT_FILE = "resumen_bin_dia.parquet"
REPORT_FILE = "run_report.json"
QUARANTINE_FILE = "rejected.jsonl"


@dataclass(frozen=True)
class PipelineConfig:
    input_path: Path
    output_dir: Path
    quarantine_dir: Path
    # Si se excluye más de este porcentaje de líneas (rechazadas + versiones
    # válidas retenidas por ambigüedad), la ejecución falla. Cuando el problema es
    # el archivo completo (otro esquema, archivo truncado), es mejor detenerse que
    # publicar un agregado incompleto.
    max_reject_ratio: float = 0.01


def run(config: PipelineConfig) -> dict[str, Any]:
    log.info("Leyendo %s", config.input_path)
    ingest = read_transactions(config.input_path)
    data_lines = ingest.lines_read - ingest.blank_lines
    rejected = len(ingest.rejections)
    reject_ratio = rejected / data_lines if data_lines else 0.0
    log.info("Lineas validas=%d, rechazadas=%d", ingest.valid.height, rejected)

    # La cuarentena se escribe siempre (vacía si no hubo rechazos). Así una
    # ejecución anterior con rechazos no deja un archivo viejo.
    write_jsonl((r.to_dict() for r in ingest.rejections), config.quarantine_dir / QUARANTINE_FILE)

    # Ids cuya versión más reciente está en cuarentena: estado vigente desconocido.
    kept, held = split_ambiguous(ingest.valid, ingest.rejected_versions())
    held_ids = sorted(held["id"].unique().to_list())
    held_approved = approved(deduplicate(held))
    held_amount_cents = int(held_approved["amount_in_cents"].sum())
    excluded_ratio = (rejected + held.height) / data_lines if data_lines else 0.0

    if data_lines == 0:
        raise DataQualityError("El archivo de entrada no tiene registros")
    if excluded_ratio > config.max_reject_ratio:
        raise DataQualityError(
            f"Tasa de exclusion {excluded_ratio:.2%} (rechazadas + retenidas) supera el umbral "
            f"{config.max_reject_ratio:.2%}; revisar {config.quarantine_dir / QUARANTINE_FILE}"
        )

    warnings = list(ingest.warnings)
    if held_ids:
        warnings.append(
            f"{len(held_ids)} ids excluidos del resumen: su version mas reciente esta en "
            f"cuarentena y su estado vigente es desconocido ({held_approved.height} aprobadas, "
            f"{held_amount_cents} centavos retenidos)"
        )
    for warning in warnings:
        log.warning(warning)

    deduped = deduplicate(kept)
    approved_df = approved(deduped)
    summary = aggregate_by_bin_day(approved_df)
    checks = assert_quality(summary, approved_df)
    log.info("Validaciones de calidad: %d/%d OK", len(checks), len(checks))

    output_path = config.output_dir / OUTPUT_FILE
    write_parquet(summary, output_path)

    status_counts = {
        row["status"]: row["len"]
        for row in deduped.group_by("status").len().sort("status").iter_rows(named=True)
    }
    report: dict[str, Any] = {
        "pipeline_version": __version__,
        "input": {
            "file": config.input_path.name,
            "sha256": ingest.input_sha256,
            "lines_read": ingest.lines_read,
            "blank_lines": ingest.blank_lines,
        },
        "validation": {
            "valid_records": ingest.valid.height,
            "rejected_records": rejected,
            "reject_ratio": round(reject_ratio, 6),
            "excluded_ratio": round(excluded_ratio, 6),
            "max_reject_ratio": config.max_reject_ratio,
            "quarantine_file": QUARANTINE_FILE,
        },
        "held": {
            "reason": "version mas reciente en cuarentena: estado vigente desconocido",
            "ids": held_ids,
            "valid_versions": held.height,
            "approved_transactions": held_approved.height,
            "approved_amount_cents": held_amount_cents,
        },
        "processing": {
            "duplicates_removed": kept.height - deduped.height,
            "unique_transactions": deduped.height,
            "status_counts": status_counts,
            "approved_transactions": approved_df.height,
            "approved_amount_cents": int(approved_df["amount_in_cents"].sum()),
        },
        "output": {
            "file": OUTPUT_FILE,
            "sha256": sha256_file(output_path),
            "rows": summary.height,
            "distinct_bins": summary["bin"].n_unique(),
            "date_min": str(summary["dia"].min()) if summary.height else None,
            "date_max": str(summary["dia"].max()) if summary.height else None,
        },
        "quality_checks": [
            {"name": c.name, "passed": c.passed, "detail": c.detail} for c in checks
        ],
        "warnings": warnings,
    }
    write_json(report, config.output_dir / REPORT_FILE)
    log.info("Salida publicada: %s (%d filas)", output_path, summary.height)
    return report

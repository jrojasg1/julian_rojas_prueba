"""Punto de entrada: ``python -m txn_pipeline``."""

from __future__ import annotations

import argparse
import logging
from pathlib import Path

from txn_pipeline.pipeline import PipelineConfig, run
from txn_pipeline.quality import DataQualityError

EXIT_OK = 0
EXIT_DATA_QUALITY = 1
EXIT_INPUT_NOT_FOUND = 2


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="txn_pipeline",
        description="Genera la vista agregada de transacciones aprobadas por BIN y día (Parquet).",
    )
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("data/input/transactions_50k.jsonl"),
        help="Archivo JSONL de entrada (default: %(default)s)",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("data/output"),
        help="Directorio de salida (default: %(default)s)",
    )
    parser.add_argument(
        "--quarantine-dir",
        type=Path,
        default=Path("data/quarantine"),
        help="Directorio de registros rechazados (default: %(default)s)",
    )
    parser.add_argument(
        "--max-reject-ratio",
        type=float,
        default=0.01,
        help=(
            "Fracción máxima de líneas excluidas (rechazadas + versiones retenidas por "
            "ambigüedad) antes de fallar (default: %(default)s)"
        ),
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    log = logging.getLogger("txn_pipeline")

    if not args.input.is_file():
        log.error("No existe el archivo de entrada: %s", args.input)
        return EXIT_INPUT_NOT_FOUND

    config = PipelineConfig(
        input_path=args.input,
        output_dir=args.output_dir,
        quarantine_dir=args.quarantine_dir,
        max_reject_ratio=args.max_reject_ratio,
    )
    try:
        report = run(config)
    except DataQualityError as exc:
        log.error("Ejecucion detenida, no se publico salida: %s", exc)
        return EXIT_DATA_QUALITY

    out = report["output"]
    log.info(
        "OK | filas=%s | bins=%s | sha256=%s", out["rows"], out["distinct_bins"], out["sha256"]
    )
    return EXIT_OK

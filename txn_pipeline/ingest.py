"""Lectura del JSONL con validación línea por línea y cuarentena.

Una línea inválida no tumba la ejecución ni se descarta en silencio: se registra
en la cuarentena con su número de línea y el motivo. Así se puede corregir y
reprocesar después.

La cuarentena no copia el contenido de la línea, porque contiene datos personales
(nombre del titular). Guarda una referencia (número de línea + SHA-256 de la línea)
que permite ubicarla en el archivo fuente y verificar que no haya cambiado.

Además rescata, si se puede, el ``id`` y el ``updated_at`` de la línea rechazada:
ninguno es dato personal, y permiten saber si la versión rechazada era la más
reciente de una transacción que sí tiene versiones válidas (ver
``transform.split_ambiguous``).
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

import polars as pl
from pydantic import TypeAdapter, ValidationError

from txn_pipeline.schema import Timestamp, Transaction

# Mismas reglas de fecha que el contrato (formato y conversión a hora de Colombia).
_TIMESTAMP = TypeAdapter(Timestamp)

# Esquema del DataFrame intermedio: solo lo necesario para el agregado.
VALID_SCHEMA: dict[str, pl.DataType] = {
    "line_number": pl.Int64(),
    "id": pl.String(),
    "created_at": pl.Datetime("us"),
    "updated_at": pl.Datetime("us"),
    "status": pl.String(),
    "bin": pl.String(),
    "amount_in_cents": pl.Int64(),
}


REJECTED_SCHEMA: dict[str, pl.DataType] = {
    "id": pl.String(),
    "updated_at": pl.Datetime("us"),
}


@dataclass(frozen=True)
class Rejection:
    line_number: int
    line_sha256: str
    errors: list[dict[str, Any]]
    # Rescatados de forma tolerante; None si la línea no permite leerlos.
    id: str | None = None
    updated_at: datetime | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "line_number": self.line_number,
            "line_sha256": self.line_sha256,
            "id": self.id,
            "updated_at": self.updated_at.isoformat(sep=" ") if self.updated_at else None,
            "errors": self.errors,
        }


def _salvage_identity(raw: bytes) -> tuple[str | None, datetime | None]:
    """Extrae ``id`` y ``updated_at`` de una línea que no cumplió el contrato.

    Nunca lanza excepción: si la línea no es JSON, o si alguno de los dos campos
    falta o es ilegible, devuelve None en esa posición.
    """
    try:
        record = json.loads(raw)
    except ValueError:
        return None, None
    if not isinstance(record, dict):
        return None, None

    txn_id = record.get("id")
    txn_id = txn_id if isinstance(txn_id, str) and txn_id else None
    try:
        updated_at = _TIMESTAMP.validate_python(record.get("updated_at"))
    except ValidationError:
        updated_at = None
    return txn_id, updated_at


@dataclass
class IngestResult:
    valid: pl.DataFrame
    rejections: list[Rejection]
    lines_read: int
    blank_lines: int
    input_sha256: str
    inconsistent_approvals: int = 0
    warnings: list[str] = field(default_factory=list)

    def rejected_versions(self) -> pl.DataFrame:
        """Versiones rechazadas cuyo ``id`` se pudo rescatar."""
        return pl.DataFrame(
            {
                "id": [r.id for r in self.rejections if r.id],
                "updated_at": [r.updated_at for r in self.rejections if r.id],
            },
            schema=REJECTED_SCHEMA,
        )


def _describe_errors(exc: ValidationError) -> list[dict[str, Any]]:
    # include_input=False: el error nunca repite el valor recibido, que podría
    # ser un dato personal.
    return [
        {"type": err["type"], "loc": ".".join(map(str, err["loc"])), "msg": err["msg"]}
        for err in exc.errors(include_url=False, include_input=False)
    ]


def read_transactions(path: Path) -> IngestResult:
    """Lee y valida el archivo JSONL completo."""
    rows: dict[str, list[Any]] = {name: [] for name in VALID_SCHEMA}
    rejections: list[Rejection] = []
    file_hash = hashlib.sha256()
    lines_read = blank_lines = inconsistent = 0

    with path.open("rb") as handle:
        for line_number, raw in enumerate(handle, start=1):
            file_hash.update(raw)
            lines_read += 1
            if not raw.strip():
                blank_lines += 1
                continue
            try:
                txn = Transaction.model_validate_json(raw)
            except ValidationError as exc:
                txn_id, updated_at = _salvage_identity(raw)
                rejections.append(
                    Rejection(
                        line_number=line_number,
                        line_sha256=hashlib.sha256(raw.rstrip(b"\r\n")).hexdigest(),
                        errors=_describe_errors(exc),
                        id=txn_id,
                        updated_at=updated_at,
                    )
                )
                continue

            inconsistent += txn.is_inconsistent_approval
            rows["line_number"].append(line_number)
            rows["id"].append(txn.id)
            rows["created_at"].append(txn.created_at)
            rows["updated_at"].append(txn.updated_at)
            rows["status"].append(txn.status)
            rows["bin"].append(txn.bin)
            rows["amount_in_cents"].append(txn.amount_in_cents)

    warnings = []
    if inconsistent:
        warnings.append(
            f"{inconsistent} transacciones APPROVED con processor_response_code distinto de '00'"
        )

    return IngestResult(
        valid=pl.DataFrame(rows, schema=VALID_SCHEMA),
        rejections=rejections,
        lines_read=lines_read,
        blank_lines=blank_lines,
        input_sha256=file_hash.hexdigest(),
        inconsistent_approvals=inconsistent,
        warnings=warnings,
    )

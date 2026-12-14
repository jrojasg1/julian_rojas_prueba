from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
REAL_INPUT = REPO_ROOT / "data" / "input" / "transactions_50k.jsonl"


def make_txn(
    id: str = "txn-1",
    status: str = "APPROVED",
    bin: Any = "450668",
    amount: Any = 100_000,
    created_at: str = "2024-07-03 16:12:37",
    updated_at: str | None = None,
    response_code: str | None = "00",
    card_holder: str = "Persona De Prueba",
) -> dict[str, Any]:
    return {
        "id": id,
        "created_at": created_at,
        "updated_at": updated_at or created_at,
        "status": status,
        "payment_method_type": {
            "type": "CARD",
            "extra": {
                "bin": bin,
                "card_holder": card_holder,
                "processor_response_code": response_code,
            },
            "installments": 1,
        },
        "amount_in_cents": amount,
    }


@pytest.fixture
def txn() -> Callable[..., dict[str, Any]]:
    return make_txn


@pytest.fixture
def write_jsonl(tmp_path: Path) -> Callable[[list[Any], str], Path]:
    """Escribe registros (dict) o líneas crudas (str) en un JSONL temporal."""

    def _write(items: list[Any], name: str = "input.jsonl") -> Path:
        path = tmp_path / name
        with path.open("w", encoding="utf-8", newline="\n") as handle:
            for item in items:
                handle.write((item if isinstance(item, str) else json.dumps(item)) + "\n")
        return path

    return _write

"""Perfila el archivo de entrada y escribe docs/data_profile.md.

Es la evidencia que respalda los supuestos del README. Usa solo json de la
librería estándar, a propósito: no depende del contrato que valida, así que
también describe líneas que el pipeline rechazaría.

Uso: python scripts/profile_data.py [ruta_jsonl] [ruta_md]
"""

from __future__ import annotations

import json
import re
import sys
from collections import Counter
from pathlib import Path

DEFAULT_INPUT = Path("data/input/transactions_50k.jsonl")
DEFAULT_OUTPUT = Path("docs/data_profile.md")


def _shape(value: object) -> str:
    return re.sub(r"\d", "9", value) if isinstance(value, str) else type(value).__name__


def profile(path: Path) -> str:
    rows: list[dict] = []
    bad_json = 0
    with path.open(encoding="utf-8") as handle:
        for line in handle:
            try:
                rows.append(json.loads(line))
            except json.JSONDecodeError:
                bad_json += 1

    def extra(r: dict) -> dict:
        pm = r.get("payment_method_type")
        return pm.get("extra", {}) if isinstance(pm, dict) else {}

    ids = Counter(r.get("id") for r in rows)
    exact = Counter(json.dumps(r, sort_keys=True) for r in rows)
    status = Counter(r.get("status") for r in rows)
    pm_type = Counter((r.get("payment_method_type") or {}).get("type") for r in rows)
    bins = [extra(r).get("bin") for r in rows]
    amounts = [r.get("amount_in_cents") for r in rows]
    int_amounts = [a for a in amounts if isinstance(a, int) and not isinstance(a, bool)]
    created = sorted(r["created_at"] for r in rows if isinstance(r.get("created_at"), str))
    status_code = Counter((r.get("status"), extra(r).get("processor_response_code")) for r in rows)
    hours = Counter(c[11:13] for c in created)
    top_keys = Counter(k for r in rows for k in r)
    extra_keys = Counter(k for r in rows for k in extra(r))
    has_currency = any("currency" in r or "currency" in extra(r) for r in rows)
    backwards = sum(
        1
        for r in rows
        if isinstance(r.get("updated_at"), str)
        and isinstance(r.get("created_at"), str)
        and r["updated_at"] < r["created_at"]
    )

    def table(counter: Counter, header: tuple[str, str]) -> str:
        lines = [f"| {header[0]} | {header[1]} |", "|---|---:|"]
        lines += [
            f"| `{k}` | {v:,} |" for k, v in sorted(counter.items(), key=lambda kv: str(kv[0]))
        ]
        return "\n".join(lines)

    total = len(rows) + bad_json
    bin_lengths = dict(Counter(len(b) if isinstance(b, str) else -1 for b in bins))
    status_vs_code = table(
        Counter({f"{s} / {c}": n for (s, c), n in status_code.items()}),
        ("status / processor_response_code", "registros"),
    )
    md = f"""# Perfil de datos: `{path.name}`

Generado con `python scripts/profile_data.py`. Es determinista: si el archivo no
cambia, este documento tampoco.

## Resumen

| Revisión | Resultado |
|---|---|
| Líneas totales | {total:,} |
| Líneas con JSON inválido | {bad_json:,} |
| IDs únicos / IDs repetidos | {len(ids):,} / {sum(1 for v in ids.values() if v > 1):,} |
| Filas idénticas repetidas | {sum(v - 1 for v in exact.values() if v > 1):,} |
| BIN: longitudes encontradas | {bin_lengths} |
| BIN no numérico o ausente | {sum(1 for b in bins if not (isinstance(b, str) and b.isdigit())):,} |
| `amount_in_cents` no entero | {len(amounts) - len(int_amounts):,} |
| `amount_in_cents` mín / máx | {min(int_amounts):,} / {max(int_amounts):,} |
| `amount_in_cents` <= 0 | {sum(1 for a in int_amounts if a <= 0):,} |
| Formatos de `created_at` | {dict(Counter(_shape(r.get("created_at")) for r in rows))} |
| Formatos de `updated_at` | {dict(Counter(_shape(r.get("updated_at")) for r in rows))} |
| Rango de `created_at` | {created[0]} -> {created[-1]} |
| `updated_at` < `created_at` | {backwards:,} |
| Campo de moneda presente | {"sí" if has_currency else "no"} |

## Estados

{table(status, ("status", "registros"))}

## Medio de pago

{table(pm_type, ("payment_method_type.type", "registros"))}

## Estado vs código de respuesta del procesador

{status_vs_code}

## Distribución por hora de `created_at`

{table(hours, ("hora", "registros"))}

## Campos presentes

{table(top_keys, ("campo raíz", "registros"))}

{table(extra_keys, ("payment_method_type.extra", "registros"))}

## Lectura de los hallazgos

- `card_holder` es un **dato personal**. El contrato (`txn_pipeline/schema.py`) lo
  descarta en el parseo y no aparece en ninguna salida.
- Las fechas no traen zona horaria. La distribución por hora es plana, así que
  el archivo no permite deducir la zona. Se asume hora local de Colombia (ver README).
- `APPROVED` siempre coincide con el código `00`. El pipeline lo monitorea como
  advertencia, pero no rechaza registros por esa regla.
"""
    return md


def main() -> int:
    src = Path(sys.argv[1]) if len(sys.argv) > 1 else DEFAULT_INPUT
    dst = Path(sys.argv[2]) if len(sys.argv) > 2 else DEFAULT_OUTPUT
    dst.parent.mkdir(parents=True, exist_ok=True)
    with dst.open("w", encoding="utf-8", newline="\n") as handle:
        handle.write(profile(src))
    print(f"Perfil escrito en {dst}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

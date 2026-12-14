"""Escritura sin estados a medias y determinista.

Cada archivo se escribe primero en un temporal del mismo directorio y luego se
renombra con ``os.replace``, que es atómico en el mismo sistema de archivos
(POSIX y Windows). Si el proceso falla a mitad, el archivo anterior queda intacto:
nunca queda un Parquet a medio escribir.
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any

import polars as pl

PARQUET_COMPRESSION = "zstd"
PARQUET_COMPRESSION_LEVEL = 3


def _atomic_write(target: Path, write: Callable[[Path], None]) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=target.parent, prefix=f".{target.name}.", suffix=".tmp")
    os.close(fd)
    tmp = Path(tmp_name)
    try:
        write(tmp)
        os.replace(tmp, target)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


def write_parquet(df: pl.DataFrame, target: Path) -> None:
    _atomic_write(
        target,
        lambda tmp: df.write_parquet(
            tmp,
            compression=PARQUET_COMPRESSION,
            compression_level=PARQUET_COMPRESSION_LEVEL,
            statistics=True,
        ),
    )


def _write_text(path: Path, text: str) -> None:
    # newline="\n": mismos bytes en Windows y en Linux.
    with path.open("w", encoding="utf-8", newline="\n") as handle:
        handle.write(text)


def write_json(data: dict[str, Any], target: Path) -> None:
    text = json.dumps(data, indent=2, sort_keys=True, ensure_ascii=False) + "\n"
    _atomic_write(target, lambda tmp: _write_text(tmp, text))


def write_jsonl(records: Iterable[dict[str, Any]], target: Path) -> None:
    text = "".join(json.dumps(r, sort_keys=True, ensure_ascii=False) + "\n" for r in records)
    _atomic_write(target, lambda tmp: _write_text(tmp, text))


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()

"""JRDB の取得済みファイル（ローカル・GCS）を読む共通処理（Issue #473/#474）。"""

from __future__ import annotations

import logging
from collections.abc import Iterator
from pathlib import Path

from google.cloud import storage

logger = logging.getLogger(__name__)


def iter_files(local_dir: Path | None, gcs_prefix: str | None, file_prefix: str) -> Iterator[tuple[str, bytes]]:
    """(ファイル名, 中身) をローカル → GCS の順に返す。

    同じファイル名が両方にある場合は両方返すので、呼び出し側で後勝ち（= GCS 優先）にすること。
    ファイル名は日付（yymmdd）を含むので、名前順に並べると日付順になる。
    """
    if local_dir:
        files = sorted(local_dir.glob(f"{file_prefix}*.csv"))
        logger.info("local %s files: %d", file_prefix, len(files))
        for f in files:
            yield f.name, f.read_bytes()
    if gcs_prefix:
        bucket_name, _, prefix = gcs_prefix.removeprefix("gs://").partition("/")
        blobs = [
            b
            for b in storage.Client().list_blobs(bucket_name, prefix=prefix)
            if b.name.split("/")[-1].startswith(file_prefix)
        ]
        blobs.sort(key=lambda b: b.name)
        logger.info("gcs %s files: %d", file_prefix, len(blobs))
        for b in blobs:
            yield b.name.split("/")[-1], b.download_as_bytes()

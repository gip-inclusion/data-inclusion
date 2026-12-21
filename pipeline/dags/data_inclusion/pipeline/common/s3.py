import io
import json
from pathlib import Path
from typing import Literal

from airflow.providers.amazon.aws.hooks import s3

# These are airflow templated values
# They will be evaluated at dag runtime
_LOGICAL_DATE_TEMPLATE = "{{ logical_date.in_timezone('Europe/Paris').date() }}"
_RUN_ID_TEMPLATE = "{{ run_id }}"


# Pointer to the latest complete marts dataset. Its content is `{"path": "<key>"}`.
#
# The files of a dataset can not be uploaded atomically, so a run directory is
# incomplete while it is being exported. The pointer is written last, in a single
# (atomic) upload : clients reading it never see a half-written dataset.
#
# It lives in a `0000-00-00` directory, next to the day directories (`2026-12-20`,
# etc.) : `data/marts/` keeps containing nothing but date-like directories, and this
# one sorts *before* all the others. Clients that list `data/marts/` and take the
# last entries to find the latest days are therefore not affected by it.
MARTS_LATEST_KEY = Path() / "data" / "marts" / "0000-00-00" / "latest.json"


def get_key_for_raw_data(source_id: str) -> Path:
    return (
        Path() / "data" / "raw" / _LOGICAL_DATE_TEMPLATE / source_id / _RUN_ID_TEMPLATE
    )


def get_key_for_marts_data() -> Path:
    return Path() / "data" / "marts" / _LOGICAL_DATE_TEMPLATE / _RUN_ID_TEMPLATE


_FACTORIES = {"raw": get_key_for_raw_data, "marts": get_key_for_marts_data}


def get_key(
    stage: Literal["raw"] | Literal["marts"],
    **kwargs,
) -> Path:
    """Generate a s3 file path to store data.

    The path should typically be extended with filenames.

    Returns:
        str: An airflow template string that should be provided
            as a task parameter (to be evaluated).
    """
    return _FACTORIES[stage](**kwargs)


def to_s3(path: str | Path, data: bytes | str | dict | list) -> str | Path:
    """Store data to s3 under the given path."""

    s3_hook = s3.S3Hook(aws_conn_id="s3")

    if isinstance(data, (dict, list)):
        data = json.dumps(data)

    if isinstance(data, str):
        data = data.encode()

    if isinstance(path, str):
        path = Path(path)

    with io.BytesIO(data) as buf:
        s3_hook.load_file_obj(
            key=str(path),
            file_obj=buf,
            replace=True,
        )

    return path


def from_s3(path: Path | str) -> Path:
    """Fetch data from s3 and store it in a local temporary file."""

    if isinstance(path, str):
        path = Path(path)

    s3_hook = s3.S3Hook(aws_conn_id="s3")

    return Path(s3_hook.download_file(key=str(path)))

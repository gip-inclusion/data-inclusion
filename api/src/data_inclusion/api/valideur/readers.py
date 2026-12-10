import dataclasses
import enum
import json
import mimetypes
import types
import typing
import zipfile
from pathlib import Path
from typing import BinaryIO

import numpy as np
import pandas as pd
import pydantic
from pydantic.fields import FieldInfo

from data_inclusion.schema import v1


class ValideurException(Exception):
    pass


class MissingSheetsException(ValideurException):
    def __init__(self, sheet_names: list[str]):
        super().__init__(f"Missing sheets: {', '.join(sheet_names)}")
        self.sheet_names = sheet_names


SHEET_NAMES = ["Structures", "Services"]

MAX_FILE_SIZE_BYTES = 5_000_000
MAX_RECORDS = 10_000


class SupportedFileTypes(enum.StrEnum):
    XLSX = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    JSON = "application/json"


class Locus(enum.StrEnum):
    """What a record position refers to."""

    LINE = "line"  # xlsx row number
    ELEMENT = "element"  # 1-based position in a JSON array


@dataclasses.dataclass(frozen=True)
class Record:
    position: int
    data: dict


@dataclasses.dataclass(frozen=True)
class Dataset:
    locus: Locus
    structures: list[Record]
    services: list[Record]


def _is_array_field(field_info: FieldInfo) -> bool:
    type_annotation = field_info.annotation

    if type_annotation is None:
        return False

    def _get_type(t: type) -> type:
        if isinstance(t, types.UnionType):
            # get first non-None type from the union
            return _get_type(
                next(_t for _t in typing.get_args(t) if _t is not type(None))
            )

        if (origin := getattr(t, "__origin__", None)) is not None:
            return _get_type(origin)

        return t

    return _get_type(type_annotation) in (list, set, np.ndarray)


def _get_array_fields(model: type[pydantic.BaseModel]) -> list[str]:
    """Return field names of array-like fields in the given Pydantic model."""
    return [
        fieldname
        for fieldname, field_info in model.model_fields.items()
        if _is_array_field(field_info)
    ]


FALSY_STRINGS = {"", "false", "faux", "0"}


def _is_truthy(value: str | None) -> bool:
    # cells are read as strings: boolean FALSE becomes "False", which is truthy
    return value is not None and value.strip().lower() not in FALSY_STRINGS


def read_xlsx(file: BinaryIO | Path) -> Dataset:
    # xlsx files are zip archives: check their metadata before decompressing
    try:
        with zipfile.ZipFile(file) as zf:
            infos = zf.infolist()
    except zipfile.BadZipFile as exc:
        raise ValideurException("Invalid xlsx file") from exc
    filenames = [i.filename for i in infos]
    size = sum(i.file_size for i in infos)
    if (
        "[Content_Types].xml" not in filenames
        or "xl/workbook.xml" not in filenames
        or len(infos) > 100
        or size > 20_000_000
        or size > 100 * sum(i.compress_size for i in infos)
    ):
        raise ValideurException("Invalid xlsx file")

    def _read(
        excel_file: pd.ExcelFile,
        sheet_name: str,
        model: type[v1.Structure] | type[v1.Service],
    ) -> list[Record]:
        df = pd.read_excel(
            excel_file,
            sheet_name=sheet_name,
            dtype=str,
            header=None,
            nrows=MAX_RECORDS + 1,  # one more than allowed, to detect larger sheets
        )
        if len(df) > MAX_RECORDS or len(df.columns) > 500:
            raise ValideurException(f"Sheet {sheet_name} is too large")
        df = df.replace({np.nan: None})
        # update index to start at 1 instead of 0, to match line numbers in Excel
        df = df.set_axis(labels=df.index + 1, axis=0)
        # use first row as column names, and drop it from the data
        df = df[1:].rename(columns=df.iloc[0].to_dict())
        # drop description and example rows
        if "__ignore__" in df.columns:
            df = df[~df["__ignore__"].map(_is_truthy)]

        # convert array-like fields from comma-separated strings to lists
        for fieldname in _get_array_fields(model):
            if fieldname in df.columns:
                df[fieldname] = (
                    df[fieldname]
                    .map(lambda s: s.split(",") if s else None)
                    .map(lambda lst: list(map(str.strip, lst)) if lst else None)
                )

        # the index holds the excel row numbers
        return [
            Record(position=int(line), data=data)
            for line, data in zip(df.index, df.to_dict(orient="records"))
        ]

    with pd.ExcelFile(file, engine="openpyxl") as excel_file:
        missing_sheet_names = [
            sheet_name
            for sheet_name in SHEET_NAMES
            if sheet_name not in excel_file.sheet_names
        ]
        if missing_sheet_names:
            raise MissingSheetsException(sheet_names=missing_sheet_names)

        return Dataset(
            locus=Locus.LINE,
            structures=_read(
                excel_file=excel_file,
                sheet_name="Structures",
                model=v1.Structure,
            ),
            services=_read(
                excel_file=excel_file,
                sheet_name="Services",
                model=v1.Service,
            ),
        )


def read_json(file: BinaryIO | Path) -> list[Record]:
    """Read a JSON array of objects, as is: no type coercion."""

    if isinstance(file, Path):
        with file.open("rb") as f:
            return read_json(file=f)

    # one more byte than allowed, to detect larger files
    content = file.read(MAX_FILE_SIZE_BYTES + 1)
    if len(content) > MAX_FILE_SIZE_BYTES:
        raise ValideurException("JSON file is too large")

    try:
        # utf-8-sig: tolerate a BOM, as some editors add one
        value = json.loads(content.decode("utf-8-sig"))
    except (UnicodeDecodeError, ValueError, RecursionError) as exc:
        raise ValideurException("Invalid JSON file") from exc

    if not isinstance(value, list):
        raise ValideurException("The top-level JSON value must be an array")

    if len(value) > MAX_RECORDS:
        raise ValideurException(f"Too many elements (max {MAX_RECORDS})")

    for position, element in enumerate(value, start=1):
        if not isinstance(element, dict):
            raise ValideurException(f"Element {position} is not an object")

    return [
        Record(position=position, data=element)
        for position, element in enumerate(value, start=1)
    ]


@dataclasses.dataclass(frozen=True)
class Upload:
    file: BinaryIO
    filename: str | None


def _check_file_type(upload: Upload, expected: SupportedFileTypes) -> None:
    if upload.filename is None:
        raise ValideurException("A filename must be provided")

    mime_type, _ = mimetypes.guess_type(upload.filename)

    if mime_type is None:
        raise ValideurException(
            f"Could not determine file type from filename: {upload.filename}"
        )

    if mime_type != expected:
        raise ValideurException(f"Unsupported file type: {mime_type}")


def read_dataset(
    *,
    xlsx: Upload | None = None,
    structures_json: Upload | None = None,
    services_json: Upload | None = None,
) -> Dataset:
    """Read either one xlsx workbook, or one JSON file per kind.

    The kind of a JSON file comes from the field it was submitted in.
    """

    has_json = structures_json is not None or services_json is not None

    if xlsx is None and not has_json:
        raise ValideurException("No file submitted")

    if xlsx is not None and has_json:
        raise ValideurException("Submit either an xlsx file or JSON files, not both")

    if xlsx is not None:
        _check_file_type(upload=xlsx, expected=SupportedFileTypes.XLSX)
        return read_xlsx(file=xlsx.file)

    def _read(upload: Upload | None) -> list[Record]:
        if upload is None:
            return []
        _check_file_type(upload=upload, expected=SupportedFileTypes.JSON)
        return read_json(file=upload.file)

    return Dataset(
        locus=Locus.ELEMENT,
        structures=_read(upload=structures_json),
        services=_read(upload=services_json),
    )

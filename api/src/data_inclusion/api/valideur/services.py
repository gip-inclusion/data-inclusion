import dataclasses
from typing import NotRequired, TypedDict

import numpy as np
import pandas as pd
import pydantic
import pydantic_core
from sqlalchemy import orm

from data_inclusion.api.valideur import readers, schemas, translations, utils
from data_inclusion.schema import v1


class ValidationError(TypedDict):
    schema: str
    field: str
    line: int
    value: object | None
    message: str
    # the record id, as a hint to locate it: it can be missing or duplicated
    id: NotRequired[str | None]


def _id_hint(data: dict) -> dict:
    record_id = data.get("id")
    if isinstance(record_id, str) and record_id != "":
        return {"id": record_id}
    return {}


def validate_dataset(
    dataset: readers.Dataset,
    db_session: orm.Session,
    structure_model: type[v1.Structure] = schemas.ValideurInputStructure,
    service_model: type[v1.Service] = schemas.ValideurInputService,
) -> list[ValidationError]:
    return [
        {**error, **_id_hint(record.data)}
        for model, records in [
            (structure_model, dataset.structures),
            (service_model, dataset.services),
        ]
        for record in records
        for error in _record_errors(
            model=model,
            position=record.position,
            data=record.data,
            db_session=db_session,
        )
    ]


def _format_error(
    model: type[v1.Structure] | type[v1.Service],
    line: int,
    error_details: pydantic_core.ErrorDetails,
) -> ValidationError:
    field, *_ = error_details["loc"]

    if error_details["type"] == "enum":
        LOC_TO_ENUM = {
            "thematiques": v1.Thematique,
            "publics": v1.Public,
        }
        if str(field) in LOC_TO_ENUM:
            error_details = utils.enum_error_message_with_suggestion(
                error_details=error_details,
                enum_cls=LOC_TO_ENUM[str(field)],
            )

    if issubclass(model, v1.Structure):
        schema_name = "Structure"
    elif issubclass(model, v1.Service):
        schema_name = "Service"
    else:
        raise RuntimeError(f"Unknown model type: {model}")

    return {
        "schema": schema_name,
        "field": str(field),
        "line": line,
        "value": error_details["input"] if error_details["type"] != "missing" else None,
        "message": translations.tr(error_details["msg"]),
    }


def _list_errors(
    model: type[v1.Structure] | type[v1.Service],
    data: dict,
    db_session: orm.Session | None,
) -> list[pydantic_core.ErrorDetails]:
    try:
        model.model_validate(
            data,
            context={
                "db_session": db_session,
                "ignore_warnings": False,
            },
        )
    except pydantic.ValidationError as exc:
        return exc.errors()

    return []


def _record_errors(
    model: type[v1.Structure] | type[v1.Service],
    position: int,
    data: dict,
    db_session: orm.Session | None,
) -> list[ValidationError]:
    return [
        _format_error(model=model, line=position, error_details=error_details)
        for error_details in _list_errors(model, data, db_session)
    ]


def list_errors(
    model: type[v1.Structure] | type[v1.Service],
    data: list[dict],
    db_session: orm.Session | None = None,
) -> list[ValidationError]:
    use_line_numbers = all("line" in d for d in data)

    return [
        error
        for index, record in enumerate(data)
        for error in _record_errors(
            model=model,
            position=record["line"] if use_line_numbers else index,
            data=record,
            db_session=db_session,
        )
    ]


@dataclasses.dataclass(frozen=True)
class Report:
    summary: dict
    rows: list[dict]


def _row_id(positions: list[int], ids: list) -> str:
    if len(set(positions)) != 1:
        return ""
    return next((i for i in ids if isinstance(i, str) and i != ""), "")


def build_report(
    dataset: readers.Dataset,
    errors: list[ValidationError],
) -> Report:
    errors_df = pd.DataFrame(
        errors,
        columns=["schema", "line", "field", "value", "message", "id"],
    )
    errors_df = errors_df.replace({np.nan: None})

    summary = {
        "structures": {
            "total": len(dataset.structures),
            "invalid": errors_df[errors_df["schema"] == "Structure"]["line"].nunique(),
            "errors": len(errors_df[errors_df["schema"] == "Structure"]),
        },
        "services": {
            "total": len(dataset.services),
            "invalid": errors_df[errors_df["schema"] == "Service"]["line"].nunique(),
            "errors": len(errors_df[errors_df["schema"] == "Service"]),
        },
    }

    errors_df = (
        errors_df.assign(value=errors_df["value"].astype(str))
        .groupby(
            by=["schema", "field", "value", "message"], as_index=False, dropna=False
        )
        .agg(positions=("line", list), ids=("id", list))
    )
    errors_df["lines"] = errors_df["positions"].map(
        lambda positions: utils.display_ranges(positions).replace("-", " à ")
    )
    # the id is only a hint for a single record: it is not part of the grouping
    errors_df["id"] = [
        _row_id(positions=positions, ids=ids)
        for positions, ids in zip(errors_df["positions"], errors_df["ids"])
    ]
    errors_df = errors_df[["schema", "lines", "field", "value", "message", "id"]]
    errors_df = errors_df.sort_values(
        by=["schema", "lines", "field"],
        ascending=[False, True, True],
    )
    errors_df = errors_df.replace(np.nan, "")

    return Report(summary=summary, rows=errors_df.to_dict("records"))

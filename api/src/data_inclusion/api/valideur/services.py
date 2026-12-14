import dataclasses
from typing import NotRequired, TypedDict

import numpy as np
import pandas as pd
import pydantic
import pydantic_core
from sqlalchemy import orm

from data_inclusion.api.valideur import readers, schemas, translations, utils
from data_inclusion.schema import v1
from data_inclusion.schema.v1 import qualite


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


class Suggestion(TypedDict):
    """A quality rule of the schema that a valid record does not fully meet."""

    schema: str
    # the id of the rule in the schema
    rule: str
    field: str
    line: int
    message: str
    id: NotRequired[str | None]


@dataclasses.dataclass(frozen=True)
class Analysis:
    errors: list[ValidationError]
    # the quality is only defined for valid records
    suggestions: list[Suggestion]
    # one per valid service
    scores: list[float]


def _schema_name(model: type[v1.Structure] | type[v1.Service]) -> str:
    if issubclass(model, v1.Structure):
        return "Structure"
    elif issubclass(model, v1.Service):
        return "Service"
    raise RuntimeError(f"Unknown model type: {model}")


def _suggestions(instance: v1.Structure | v1.Service) -> list[qualite.Suggestion]:
    try:
        return qualite.suggestions(instance)
    except ValueError:
        # a few valid records fall outside the cases the rules handle
        return []


def _score(instance: v1.Structure | v1.Service) -> float | None:
    if not isinstance(instance, v1.Service):
        return None
    try:
        score, _ = qualite.score(instance)
    except ValueError:
        return None
    return score


def analyze_dataset(
    dataset: readers.Dataset,
    db_session: orm.Session | None,
    structure_model: type[v1.Structure] = schemas.ValideurInputStructure,
    service_model: type[v1.Service] = schemas.ValideurInputService,
) -> Analysis:
    errors: list[ValidationError] = []
    suggestions: list[Suggestion] = []
    scores: list[float] = []

    for model, records in [
        (structure_model, dataset.structures),
        (service_model, dataset.services),
    ]:
        for record in records:
            instance, errors_details = _validate(model, record.data, db_session)
            errors.extend(
                {
                    **_format_error(
                        model=model,
                        line=record.position,
                        error_details=error_details,
                    ),
                    **_id_hint(record.data),
                }
                for error_details in errors_details
            )

            if instance is None:
                continue

            suggestions.extend(
                {
                    "schema": _schema_name(model),
                    "rule": suggestion["type"],
                    "field": ", ".join(suggestion["champs"]),
                    "line": record.position,
                    "message": suggestion["msg"],
                    **_id_hint(record.data),
                }
                for suggestion in _suggestions(instance)
            )
            score = _score(instance)
            if score is not None:
                scores.append(score)

    return Analysis(errors=errors, suggestions=suggestions, scores=scores)


def validate_dataset(
    dataset: readers.Dataset,
    db_session: orm.Session | None,
    structure_model: type[v1.Structure] = schemas.ValideurInputStructure,
    service_model: type[v1.Service] = schemas.ValideurInputService,
) -> list[ValidationError]:
    return analyze_dataset(
        dataset=dataset,
        db_session=db_session,
        structure_model=structure_model,
        service_model=service_model,
    ).errors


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

    return {
        "schema": _schema_name(model),
        "field": str(field),
        "line": line,
        "value": error_details["input"] if error_details["type"] != "missing" else None,
        "message": translations.tr(error_details["msg"]),
    }


def _validate(
    model: type[v1.Structure] | type[v1.Service],
    data: dict,
    db_session: orm.Session | None,
) -> tuple[v1.Structure | v1.Service | None, list[pydantic_core.ErrorDetails]]:
    try:
        instance = model.model_validate(
            data,
            context={"db_session": db_session},
        )
    except pydantic.ValidationError as exc:
        return None, exc.errors()

    return instance, []


def _list_errors(
    model: type[v1.Structure] | type[v1.Service],
    data: dict,
    db_session: orm.Session | None,
) -> list[pydantic_core.ErrorDetails]:
    _, errors_details = _validate(model, data, db_session)
    return errors_details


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


def _row_records(positions: list[int], ids: list, locus: readers.Locus) -> list[str]:
    """Name each record of a row by its id, or by its position without one."""

    fallback = "ligne {}" if locus == readers.Locus.LINE else "n° {}"
    # a record can appear several times in a row
    id_by_position = dict(zip(positions, ids))
    return [
        id_ if isinstance(id_, str) and id_ != "" else fallback.format(position)
        for position, id_ in sorted(id_by_position.items())
    ]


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


@dataclasses.dataclass(frozen=True)
class QualityReport:
    # the number of services with a score
    count: int
    average: float | None
    # one row per unmet quality rule, laid out like the rows of the errors report
    rows: list[dict]


def build_quality_report(
    scores: list[float],
    suggestions: list[Suggestion],
    locus: readers.Locus,
) -> QualityReport:
    by_rule: dict[tuple[str, str], list[Suggestion]] = {}
    for suggestion in suggestions:
        by_rule.setdefault((suggestion["schema"], suggestion["rule"]), []).append(
            suggestion
        )

    rows = []
    # structures first, as in the errors report, then the rules unmet by the
    # most records
    for (schema, _), group in sorted(
        by_rule.items(),
        key=lambda item: (item[0][0] != "Structure", -len(item[1])),
    ):
        rows.append(
            {
                "schema": schema,
                "field": group[0]["field"],
                # valid records have an id, for xlsx and json alike
                "records": _row_records(
                    positions=[s["line"] for s in group],
                    ids=[s.get("id") for s in group],
                    locus=locus,
                ),
                "message": group[0]["message"],
            }
        )

    return QualityReport(
        count=len(scores),
        average=round(sum(scores) / len(scores), 2) if scores else None,
        rows=rows,
    )

import threading
from pathlib import Path
from typing import Annotated

import fastapi
from fastapi import templating

from data_inclusion.api.core import db
from data_inclusion.api.valideur import (
    readers,
    services as valideur_services,
    utils,
)

TEMPLATES_DIR = Path(__file__).parent / "templates"

app = fastapi.FastAPI()

templates = templating.Jinja2Templates(directory=TEMPLATES_DIR)
templates.env.filters["backticks_to_strong"] = utils.backticks_to_strong

MAX_FILE_SIZE_BYTES = readers.MAX_FILE_SIZE_BYTES

analyze_lock = threading.Lock()


@app.exception_handler(readers.ValideurException)
def valideur_exception_handler(
    request: fastapi.Request, exc: readers.ValideurException
) -> fastapi.Response:
    if isinstance(exc, readers.MissingSheetsException):
        # 200 so that htmx swaps the fragment in
        return templates.TemplateResponse(
            request=request,
            name="fragments/missing_sheets.html",
            context={
                "request": request,
                "expected_sheet_names": readers.SHEET_NAMES,
                "missing_sheet_names": exc.sheet_names,
            },
        )

    return fastapi.responses.JSONResponse(
        status_code=422,
        content={"detail": str(exc)},
    )


def _to_upload(file: fastapi.UploadFile | None) -> readers.Upload | None:
    # browsers send an empty file input as a part with an empty filename
    if file is None or not file.filename:
        return None

    if file.size > MAX_FILE_SIZE_BYTES:
        raise fastapi.HTTPException(status_code=413)

    return readers.Upload(file=file.file, filename=file.filename)


@app.post(path="/fragments/analyze")
def results(
    request: fastapi.Request,
    dataset: Annotated[fastapi.UploadFile | None, fastapi.File()] = None,
    structures: Annotated[fastapi.UploadFile | None, fastapi.File()] = None,
    services: Annotated[fastapi.UploadFile | None, fastapi.File()] = None,
    db_session=fastapi.Depends(db.get_session),
):
    uploads = {
        "xlsx": _to_upload(file=dataset),
        "structures_json": _to_upload(file=structures),
        "services_json": _to_upload(file=services),
    }

    # one analysis at a time per worker
    if analyze_lock.locked():
        raise fastapi.HTTPException(status_code=503)
    with analyze_lock:
        data = readers.read_dataset(**uploads)
        analysis = valideur_services.analyze_dataset(
            dataset=data, db_session=db_session
        )
        report = valideur_services.build_report(dataset=data, errors=analysis.errors)
        quality = valideur_services.build_quality_report(
            scores=analysis.scores,
            suggestions=analysis.suggestions,
            locus=data.locus,
        )

    return templates.TemplateResponse(
        request=request,
        name="fragments/results.html",
        context={
            "request": request,
            "locus": data.locus,
            "summary_dict": report.summary,
            "errors_records": report.rows,
            "quality": quality,
        },
    )


@app.get(path="/")
def valideur(
    request: fastapi.Request,
):
    return templates.TemplateResponse(
        request=request,
        name="valideur.html",
        context={
            "request": request,
            "xlsx_file_type": readers.SupportedFileTypes.XLSX,
            "max_file_size_bytes": MAX_FILE_SIZE_BYTES,
        },
    )

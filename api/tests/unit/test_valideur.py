import datetime
import io
import json
import zipfile
from pathlib import Path

import openpyxl
import pydantic
import pytest

from data_inclusion.api.valideur import readers, schemas, services, translations, utils
from data_inclusion.schema import v1


def has_error(
    errors_details: list[services.ValidationError],
    fieldname: str | None = None,
    message: str | None = None,
) -> bool:
    def match(error: services.ValidationError) -> bool:
        cond = True

        if fieldname is not None:
            cond = cond and error["field"] == fieldname

        if message is not None:
            cond = cond and error["message"] == message

        return cond

    return any(match(error) for error in errors_details)


@pytest.mark.parametrize(
    ("items", "expected"),
    [
        ([], ""),
        ([1], "1"),
        ([1, 2, 3], "1-3"),
        ([1, 3, 4, 5, 7], "1, 3-5, 7"),
    ],
)
def test_display_ranges(items, expected):
    assert utils.display_ranges(items) == expected


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("Champ requis", "Champ requis"),
        (
            "Déplacer le numéro dans le champ `telephone`.",
            "Déplacer le numéro dans le champ <strong>telephone</strong>.",
        ),
        ("`a` et `b`", "<strong>a</strong> et <strong>b</strong>"),
        # the text is escaped, an unpaired backtick is left as is
        ("<b> & `x", "&lt;b&gt; &amp; `x"),
    ],
)
def test_backticks_to_strong(text, expected):
    assert str(utils.backticks_to_strong(text)) == expected


@pytest.mark.parametrize(
    ("input_thematiques", "expected_message"),
    [
        (
            [v1.Thematique.FAMILLE__GARDE_DENFANTS.value, "foobar"],
            "La valeur 'foobar' n'existe pas",
        ),
        (
            # typo
            [v1.Thematique.FAMILLE__GARDE_DENFANTS.value, "famille--garde-denfant"],
            "La valeur 'famille--garde-denfant' n'existe pas. Vouliez-vous dire 'famille--garde-denfants' ?",  # noqa: E501
        ),
    ],
)
def test_enum_error_message_with_suggestion(
    input_thematiques: list[str], expected_message: str
):
    error_detail = None
    try:
        v1.Service.model_validate({"thematiques": input_thematiques})
    except pydantic.ValidationError as err:
        errors_details = err.errors()
        for error in errors_details:
            if error["type"] == "enum" and error["loc"][0] == "thematiques":
                error_detail = error
                break

    if error_detail is None:
        pytest.fail()

    assert (
        utils.enum_error_message_with_suggestion(
            error_details=error_detail,
            enum_cls=v1.Thematique,
        )["msg"]
        == expected_message
    )


@pytest.mark.parametrize(
    ("msg", "expected"),
    [
        ("Field required", "Champ requis"),
        (
            "String should have at least 6 characters",
            "La chaîne doit contenir au moins 6 caractères",
        ),
    ],
)
def test_tr(msg, expected):
    assert translations.tr(msg) == expected


@pytest.mark.parametrize(
    ("model", "data", "expected_message"),
    [
        (
            schemas.ValideurInputStructure,
            {"code_insee": "00000"},
            "Le code commune 00000 n'existe pas",
        ),
        (
            schemas.ValideurInputService,
            {"thematiques": ["logement-hebergement--louer-un-appartement"]},
            "La valeur 'logement-hebergement--louer-un-appartement' n'existe pas."
            " Vouliez-vous dire 'logement-hebergement--louer-un-logement' ?",
        ),
    ],
)
def test_list_errors(
    db_session,
    model,
    data,
    expected_message,
):
    assert has_error(
        message=expected_message,
        errors_details=services.list_errors(
            model=model, data=[data], db_session=db_session
        ),
    )


def test_list_errors_with_line_numbers():
    data = [
        {"line": 1, "source": "dora", "id": "foo", "date_maj": "2026-01-01"},
        {"line": 5, "source": "dora", "id": "bar", "date_maj": "2026-01-01"},
    ]

    assert services.list_errors(
        model=schemas.ValideurInputStructure, data=data, db_session=None
    ) == [
        {
            "schema": "Structure",
            "field": "nom",
            "line": 1,
            "value": None,
            "message": "Champ requis",
        },
        {
            "schema": "Structure",
            "field": "nom",
            "line": 5,
            "value": None,
            "message": "Champ requis",
        },
    ]


def list_errors_ignore_source_field():
    assert not has_error(
        fieldname="source",
        message="Champ requis",
        errors_details=services.list_errors(
            model=schemas.ValideurInputStructure,
            data=[{"id": "foo"}],
            db_session=None,
        ),
    )


def _error(schema: str, line: int, field: str, value, message: str) -> dict:
    return {
        "schema": schema,
        "line": line,
        "field": field,
        "value": value,
        "message": message,
    }


def _records(n: int) -> list[readers.Record]:
    return [readers.Record(position=i, data={}) for i in range(1, n + 1)]


def _report(n_structures: int, n_services: int, errors: list) -> services.Report:
    return services.build_report(
        dataset=readers.Dataset(
            locus=readers.Locus.LINE,
            structures=_records(n_structures),
            services=_records(n_services),
        ),
        errors=errors,
    )


def test_build_report():
    report = _report(
        n_structures=6,
        n_services=4,
        errors=[
            _error("Service", 4, "thematiques", ["foo"], "Valeur invalide"),
            _error("Structure", 5, "code_insee", "00000", "Code inconnu"),
            _error("Structure", 1, "nom", None, "Champ requis"),
            _error("Structure", 2, "nom", None, "Champ requis"),
            _error("Structure", 3, "nom", None, "Champ requis"),
            _error("Structure", 3, "code_insee", "00000", "Code inconnu"),
        ],
    )

    assert report.summary == {
        "structures": {"total": 6, "invalid": 4, "errors": 5},
        "services": {"total": 4, "invalid": 1, "errors": 1},
    }
    assert report.rows == [
        {
            "schema": "Structure",
            "lines": "1 à 3",
            "field": "nom",
            "value": "",
            "message": "Champ requis",
            "id": "",
        },
        {
            "schema": "Structure",
            "lines": "3, 5",
            "field": "code_insee",
            "value": "00000",
            "message": "Code inconnu",
            "id": "",
        },
        {
            "schema": "Service",
            "lines": "4",
            "field": "thematiques",
            "value": "['foo']",
            "message": "Valeur invalide",
            "id": "",
        },
    ]


def test_build_report_without_errors():
    report = _report(n_structures=2, n_services=0, errors=[])

    assert report.summary == {
        "structures": {"total": 2, "invalid": 0, "errors": 0},
        "services": {"total": 0, "invalid": 0, "errors": 0},
    }
    assert report.rows == []


def test_readers(fixtures_dir: Path):
    with (fixtures_dir / "dataset.xlsx").open("rb") as f:
        dataset = readers.read_dataset(
            xlsx=readers.Upload(file=f, filename="dataset.xlsx")
        )

    assert dataset.locus == readers.Locus.LINE
    assert dataset.structures
    assert dataset.services


def _upload(filename: str, content: bytes) -> readers.Upload:
    return readers.Upload(file=io.BytesIO(content), filename=filename)


def test_read_dataset_json():
    dataset = readers.read_dataset(
        services_json=_upload("services.json", b'[{"id": "foo"}]'),
    )

    assert dataset == readers.Dataset(
        locus=readers.Locus.ELEMENT,
        structures=[],
        services=[readers.Record(position=1, data={"id": "foo"})],
    )


@pytest.mark.parametrize(
    ("uploads", "match"),
    [
        ({}, "No file"),
        (
            {
                "xlsx": _upload("dataset.xlsx", b""),
                "structures_json": _upload("structures.json", b"[]"),
            },
            "either",
        ),
        ({"xlsx": _upload("dataset.json", b"[]")}, "Unsupported file type"),
        ({"structures_json": _upload("s.xlsx", b"")}, "Unsupported file type"),
        ({"services_json": _upload("services", b"[]")}, "Could not determine"),
    ],
    ids=["nothing", "mixed", "json-as-xlsx", "xlsx-as-json", "no-extension"],
)
def test_read_dataset_rejects(uploads, match):
    with pytest.raises(readers.ValideurException, match=match):
        readers.read_dataset(**uploads)


def _zip(members: dict[str, bytes]) -> io.BytesIO:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, data in members.items():
            zf.writestr(name, data)
    buf.seek(0)
    return buf


@pytest.mark.parametrize(
    "file",
    [
        io.BytesIO(b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1" + b"\0" * 512),
        _zip({"mimetype": b"application/vnd.oasis.opendocument.spreadsheet"}),
        _zip({"[Content_Types].xml": b"", "xl/workbook.bin": b""}),
    ],
    ids=["xls", "ods", "xlsb"],
)
def test_read_file_rejects_other_formats(file):
    with pytest.raises(readers.ValideurException, match="Invalid xlsx file"):
        readers.read_xlsx(file=file)


def test_read_file_rejects_high_compression_ratio():
    buf = _zip(
        {
            "[Content_Types].xml": b"",
            "xl/workbook.xml": b"",
            "xl/padding.xml": b"\0" * 1_000_000,
        }
    )

    with pytest.raises(readers.ValideurException, match="Invalid xlsx file"):
        readers.read_xlsx(file=buf)


def _xlsx(sheet_names: list[str]) -> io.BytesIO:
    wb = openpyxl.Workbook(write_only=True)
    for sheet_name in sheet_names:
        wb.create_sheet(sheet_name).append(["__ignore__"])
    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    return buf


@pytest.mark.parametrize(
    ("sheet_names", "expected_missing_sheet_names"),
    [
        (["Structures"], ["Services"]),
        (["Services"], ["Structures"]),
        (["Feuil1"], ["Structures", "Services"]),
    ],
)
def test_read_file_rejects_missing_sheets(sheet_names, expected_missing_sheet_names):
    with pytest.raises(readers.MissingSheetsException) as exc_info:
        readers.read_xlsx(file=_xlsx(sheet_names=sheet_names))

    assert exc_info.value.sheet_names == expected_missing_sheet_names


@pytest.mark.parametrize(
    ("n_rows", "n_columns"),
    [(10_001, 1), (1, 501)],
)
def test_read_file_rejects_large_sheets(n_rows, n_columns):
    wb = openpyxl.Workbook(write_only=True)
    for sheet_name in ["Structures", "Services"]:
        ws = wb.create_sheet(sheet_name)
        for _ in range(n_rows):
            ws.append(["x"] * n_columns)
    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)

    with pytest.raises(readers.ValideurException, match="too large"):
        readers.read_xlsx(file=buf)


@pytest.mark.parametrize(
    ("ignore_value", "expected_n_rows"),
    [
        (None, 1),
        (False, 1),
        ("FALSE", 1),
        ("faux", 1),
        (0, 1),
        (True, 0),
        ("VRAI", 0),
        ("x", 0),
    ],
)
def test_read_file_ignore_column(ignore_value, expected_n_rows):
    wb = openpyxl.Workbook(write_only=True)
    for sheet_name in ["Structures", "Services"]:
        ws = wb.create_sheet(sheet_name)
        ws.append(["__ignore__", "id"])
        ws.append([ignore_value, "foo"])
    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)

    dataset = readers.read_xlsx(file=buf)

    assert len(dataset.structures) == expected_n_rows
    assert len(dataset.services) == expected_n_rows


def test_read_file_without_ignore_column():
    wb = openpyxl.Workbook(write_only=True)
    for sheet_name in ["Structures", "Services"]:
        ws = wb.create_sheet(sheet_name)
        ws.append(["id"])
        ws.append(["foo"])
    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)

    dataset = readers.read_xlsx(file=buf)

    assert len(dataset.structures) == 1
    assert len(dataset.services) == 1


def test_read_xlsx_positions_are_excel_row_numbers():
    wb = openpyxl.Workbook(write_only=True)
    for sheet_name in ["Structures", "Services"]:
        ws = wb.create_sheet(sheet_name)
        ws.append(["__ignore__", "id", "line"])
        ws.append(["x", "example", None])
        ws.append([None, "foo", None])
        ws.append([None, "bar", "42"])
    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)

    dataset = readers.read_xlsx(file=buf)

    assert dataset.locus == readers.Locus.LINE
    for records in [dataset.structures, dataset.services]:
        assert [r.position for r in records] == [3, 4]
        assert [r.data["id"] for r in records] == ["foo", "bar"]
        # a producer's own "line" column is data, not the position
        assert [r.data["line"] for r in records] == [None, "42"]


def _json(value) -> io.BytesIO:
    return io.BytesIO(json.dumps(value).encode())


def test_read_json():
    records = readers.read_json(file=_json([{"id": "foo"}, {"id": "bar"}, {}]))

    assert records == [
        readers.Record(position=1, data={"id": "foo"}),
        readers.Record(position=2, data={"id": "bar"}),
        readers.Record(position=3, data={}),
    ]


def test_read_json_keeps_native_values():
    (record,) = readers.read_json(
        file=_json([{"nom": None, "thematiques": ["a", "b"], "line": 42}])
    )

    assert record.data == {"nom": None, "thematiques": ["a", "b"], "line": 42}
    assert "id" not in record.data


@pytest.mark.parametrize(
    ("content", "match"),
    [
        (b"[{", "Invalid JSON"),
        (b'["\xff"]', "Invalid JSON"),
        (b'{"id": "foo"}', "must be an array"),
        (b'[{"id": "foo"}, "bar"]', "Element 2 is not an object"),
        (json.dumps([{}] * 10_001).encode(), "Too many elements"),
        (b" " * (readers.MAX_FILE_SIZE_BYTES + 1), "too large"),
    ],
    ids=[
        "invalid-json",
        "invalid-utf8",
        "top-level-object",
        "non-object-element",
        "too-many-elements",
        "too-large",
    ],
)
def test_read_json_rejects(content, match):
    with pytest.raises(readers.ValideurException, match=match):
        readers.read_json(file=io.BytesIO(content))


def _json_dataset(
    structures: list[dict] | None = None,
    services: list[dict] | None = None,
) -> readers.Dataset:
    return readers.Dataset(
        locus=readers.Locus.ELEMENT,
        structures=readers.read_json(file=_json(structures or [])),
        services=readers.read_json(file=_json(services or [])),
    )


def test_validate_dataset_json_array_field_as_string():
    errors = services.validate_dataset(
        dataset=_json_dataset(
            services=[{"thematiques": "famille--garde-denfants, famille--x"}]
        ),
        db_session=None,
    )

    assert has_error(
        errors_details=errors,
        fieldname="thematiques",
        message="La valeur doit être un set valide",
    )


def test_validate_dataset_json_absent_and_null():
    errors = services.validate_dataset(
        dataset=_json_dataset(structures=[{"id": "foo"}, {"id": "bar", "nom": None}]),
        db_session=None,
    )

    nom_errors = [e for e in errors if e["field"] == "nom"]
    assert nom_errors == [
        {
            "schema": "Structure",
            "field": "nom",
            "line": 1,
            "value": None,
            "message": "Champ requis",
            "id": "foo",
        },
        {
            "schema": "Structure",
            "field": "nom",
            "line": 2,
            "value": None,
            "message": "La valeur doit être une chaîne de caractères valide",
            "id": "bar",
        },
    ]


@pytest.mark.parametrize(
    "record",
    [{}, {"id": None}, {"id": ""}, {"id": 42}],
    ids=["absent", "null", "empty", "not-a-string"],
)
def test_validate_dataset_without_id_hint(record):
    errors = services.validate_dataset(
        dataset=_json_dataset(structures=[record]),
        db_session=None,
    )

    assert errors
    assert all("id" not in e for e in errors)


def test_build_report_id_hint():
    report = _report(
        n_structures=4,
        n_services=0,
        errors=[
            {**_error("Structure", 1, "nom", None, "Champ requis"), "id": "a"},
            {**_error("Structure", 2, "nom", None, "Champ requis"), "id": "b"},
            {**_error("Structure", 3, "siret", "1", "Invalide"), "id": "c"},
            _error("Structure", 4, "siret", "2", "Invalide"),
        ],
    )

    assert [(r["lines"], r["id"]) for r in report.rows] == [
        ("1 à 2", ""),
        ("3", "c"),
        ("4", ""),
    ]


def _service(**kwargs) -> dict:
    return {
        "id": "s1",
        "structure_id": "foo",
        "nom": "Aide aux démarches",
        "description": "a" * 250,
        "date_maj": datetime.date.today().isoformat(),
        **kwargs,
    }


def _structure(**kwargs) -> dict:
    return {
        "id": "foo",
        "nom": "Centre social Le Tournesol",
        "date_maj": datetime.date.today().isoformat(),
        **kwargs,
    }


def test_analyze_dataset_scores_valid_services_only():
    analysis = services.analyze_dataset(
        dataset=_json_dataset(
            structures=[_structure()],
            services=[
                _service(thematiques=["famille--garde-denfants"], frais="gratuit"),
                _service(nom=None),
                # valid, but the score is undefined for it
                _service(frais="payant", frais_precisions=""),
            ],
        ),
        db_session=None,
    )

    assert has_error(errors_details=analysis.errors, fieldname="nom")
    assert analysis.scores == [0.57]


def test_analyze_dataset_suggestions():
    analysis = services.analyze_dataset(
        dataset=_json_dataset(
            structures=[_structure(nom="Centre social Le Tournesol.")],
            services=[
                _service(id="s1", publics=["tous-publics"], frais="gratuit"),
                # invalid records get errors, not suggestions
                _service(id="s2", nom=None),
            ],
        ),
        db_session=None,
    )

    # a name ending with a dot is not an error
    assert [e["line"] for e in analysis.errors] == [2]
    assert {
        "schema": "Structure",
        "rule": "011",
        "field": "nom",
        "line": 1,
        "message": "Retirer le point à la fin du nom.",
        "id": "foo",
    } in analysis.suggestions
    service_suggestions = [s for s in analysis.suggestions if s["schema"] == "Service"]
    assert {s["line"] for s in service_suggestions} == {1}
    assert {s["field"] for s in service_suggestions} >= {
        "thematiques",
        # a rule on several fields lists them all
        "modes_mobilisation, mobilisable_par",
    }
    assert "publics" not in {s["field"] for s in service_suggestions}


def _suggestion(
    schema: str, rule: str, line: int, id: str | None = None
) -> services.Suggestion:
    suggestion: services.Suggestion = {
        "schema": schema,
        "rule": rule,
        "field": f"field-{rule}",
        "line": line,
        "message": f"message-{rule}",
    }
    if id is not None:
        suggestion["id"] = id
    return suggestion


def test_build_quality_report():
    quality = services.build_quality_report(
        scores=[0.0, 0.2, 0.39, 0.8, 1.0],
        suggestions=[
            _suggestion("Service", "007", 5, "bar"),
            _suggestion("Service", "003", 1, "s1"),
            _suggestion("Service", "003", 2, "s2"),
            # valid records have an id; the position is only a safety net
            _suggestion("Service", "003", 3),
            _suggestion("Structure", "011", 4, "foo"),
        ],
        locus=readers.Locus.LINE,
    )

    assert quality.count == 5
    assert quality.average == 0.48
    # structures first, then the rules unmet by the most records
    assert quality.rows == [
        {
            "schema": "Structure",
            "field": "field-011",
            "records": ["foo"],
            "message": "message-011",
        },
        {
            "schema": "Service",
            "field": "field-003",
            "records": ["s1", "s2", "ligne 3"],
            "message": "message-003",
        },
        {
            "schema": "Service",
            "field": "field-007",
            "records": ["bar"],
            "message": "message-007",
        },
    ]


def test_build_quality_report_empty():
    quality = services.build_quality_report(
        scores=[], suggestions=[], locus=readers.Locus.ELEMENT
    )

    assert quality.count == 0
    assert quality.average is None
    assert quality.rows == []

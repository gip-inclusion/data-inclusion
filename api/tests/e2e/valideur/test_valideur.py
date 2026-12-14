import io
import json
from pathlib import Path
from unittest import mock

import openpyxl
import pytest
from playwright import sync_api as pw

from data_inclusion.api.valideur import readers, routes


@pytest.mark.playwright
@pytest.mark.parametrize(
    ("filename"),
    [
        ("dataset.xlsx"),
    ],
)
def test_valideur(snapshot, fixture_path: Path, page: pw.Page):
    response = page.goto("/valideur")
    assert response is not None
    assert response.status == 200

    pw.expect(page).to_have_title("Valideur data·inclusion")

    file_input = page.get_by_label("Sélectionner un fichier Excel")
    file_input.set_input_files(fixture_path)

    results_heading = page.get_by_text("Résultat de l'analyse")
    pw.expect(results_heading).to_be_visible()

    assert page.locator("body").aria_snapshot() == snapshot()


@pytest.mark.playwright
def test_valideur_json(snapshot, fixtures_dir: Path, page: pw.Page):
    response = page.goto("/valideur")
    assert response is not None
    assert response.status == 200

    page.get_by_role("tab", name="JSON").click()
    structures_input = page.get_by_label("Sélectionner un fichier structures")
    structures_input.set_input_files(fixtures_dir / "structures.json")
    services_input = page.get_by_label("Sélectionner un fichier services")
    services_input.set_input_files(fixtures_dir / "services.json")
    page.get_by_role("button", name="Analyser").click()

    results_heading = page.get_by_text("Résultat de l'analyse")
    pw.expect(results_heading).to_be_visible()

    assert page.locator("body").aria_snapshot() == snapshot()


@pytest.mark.parametrize(
    ("filename", "expected_status_code"),
    [
        ("dataset.xlsx", 200),
        ("dataset.csv", 422),
        ("dataset.json", 422),
    ],
)
def test_upload_files(api_client, filename, fixture_path: Path, expected_status_code):
    content = fixture_path.read_bytes() if fixture_path is not None else b""

    response = api_client.post(
        "/valideur/fragments/analyze", files={"dataset": (filename, content)}
    )
    assert response.status_code == expected_status_code


@pytest.mark.parametrize(
    "sheet_names",
    [["Structures"], ["Services"], ["Feuil1"]],
)
def test_upload_missing_sheets(api_client, sheet_names):
    wb = openpyxl.Workbook(write_only=True)
    for sheet_name in sheet_names:
        wb.create_sheet(sheet_name)
    buf = io.BytesIO()
    wb.save(buf)

    response = api_client.post(
        "/valideur/fragments/analyze",
        files={"dataset": ("dataset.xlsx", buf.getvalue())},
    )

    assert response.status_code == 200
    text = " ".join(response.text.split())
    assert "Onglet(s) manquant(s)" in text
    assert (
        "Votre fichier doit contenir un onglet « Structures » "
        "et un onglet « Services »." in text
    )


@pytest.mark.parametrize(
    ("field", "filename"),
    [
        ("dataset", "dataset.xlsx"),
        ("structures", "structures.json"),
        ("services", "services.json"),
    ],
)
def test_upload_too_large_is_rejected_before_reading(
    api_client, monkeypatch, field, filename
):
    read_dataset = mock.Mock()
    monkeypatch.setattr(readers, "read_dataset", read_dataset)

    content = b"\0" * (routes.MAX_FILE_SIZE_BYTES + 1)
    response = api_client.post(
        "/valideur/fragments/analyze", files={field: (filename, content)}
    )
    assert response.status_code == 413
    read_dataset.assert_not_called()


def test_valideur_page_forms(api_client):
    response = api_client.get("/valideur/")

    assert response.status_code == 200
    html = response.text
    assert 'name="dataset"' in html
    assert 'name="structures"' in html
    assert 'name="services"' in html
    assert "Analyser" in html
    assert "Sélectionner un fichier Excel" in html
    # the xlsx tab is the one selected by default
    assert html.count("fr-tabs__panel--selected") == 1
    assert html.index("fr-tabs__panel--selected") < html.index('name="dataset"')
    assert html.index('name="dataset"') < html.index('id="tab-json-panel"')
    xlsx_accept = f'accept="{readers.SupportedFileTypes.XLSX.value}"'
    assert xlsx_accept in html
    assert 'accept=".json,application/json"' in html


def _json_file(filename: str, records: list[dict]) -> tuple[str, bytes]:
    return (filename, json.dumps(records).encode())


def _text(response) -> str:
    return " ".join(response.text.split())


@pytest.mark.parametrize(
    ("n_structures", "n_services"),
    [(2, 0), (0, 3), (2, 3)],
    ids=["structures-only", "services-only", "both"],
)
def test_upload_json(api_client, n_structures, n_services):
    files = {}
    if n_structures:
        files["structures"] = _json_file("s.json", [{"id": "foo"}] * n_structures)
    if n_services:
        files["services"] = _json_file("s.json", [{"id": "bar"}] * n_services)

    response = api_client.post("/valideur/fragments/analyze", files=files)

    assert response.status_code == 200
    text = _text(response)
    assert f"{n_structures} structure(s) analysée(s)" in text
    assert f"{n_services} service(s) analysé(s)" in text
    assert "Élément(s)" in text
    assert "Ligne(s)" not in text


def test_upload_xlsx_shows_lines(api_client, fixtures_dir: Path):
    response = api_client.post(
        "/valideur/fragments/analyze",
        files={
            "dataset": ("dataset.xlsx", (fixtures_dir / "dataset.xlsx").read_bytes())
        },
    )

    assert response.status_code == 200
    text = _text(response)
    assert "Ligne(s)" in text
    assert "Élément(s)" not in text


def test_upload_json_shows_id_hint(api_client):
    response = api_client.post(
        "/valideur/fragments/analyze",
        files={"structures": _json_file("s.json", [{"id": "mon-id-unique"}])},
    )

    assert response.status_code == 200
    assert "mon-id-unique" in response.text


@pytest.mark.parametrize(
    "files",
    [
        {},
        {
            "dataset": ("dataset.xlsx", b""),
            "structures": _json_file("s.json", []),
        },
        {"structures": ("structures.xlsx", b"")},
        {"services": ("services.csv", b"")},
    ],
    ids=["no-file", "xlsx-and-json", "xlsx-as-structures", "csv-as-services"],
)
def test_upload_rejected(api_client, files):
    response = api_client.post("/valideur/fragments/analyze", files=files)

    assert response.status_code == 422


def test_upload_empty_part_is_absent(api_client):
    # browsers send an empty file input as a part with an empty filename
    boundary = "boundary"
    body = (
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="dataset"; filename=""\r\n'
        "Content-Type: application/octet-stream\r\n\r\n"
        "\r\n"
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="structures"; filename=""\r\n'
        "Content-Type: application/octet-stream\r\n\r\n"
        "\r\n"
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="services"; filename="services.json"\r\n'
        "Content-Type: application/json\r\n\r\n"
        '[{"id": "foo"}]\r\n'
        f"--{boundary}--\r\n"
    ).encode()

    response = api_client.post(
        "/valideur/fragments/analyze",
        content=body,
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
    )

    assert response.status_code == 200
    text = _text(response)
    assert "0 structure(s) analysée(s)" in text
    assert "1 service(s) analysé(s)" in text


def test_upload_too_many_parts(api_client):
    response = api_client.post(
        "/valideur/fragments/analyze",
        files=[("dataset", ("dataset.xlsx", b""))] * 1001,
    )
    assert response.status_code == 400


def test_upload_while_another_analysis_runs(api_client, fixtures_dir: Path):
    content = (fixtures_dir / "dataset.xlsx").read_bytes()

    with routes.analyze_lock:
        response = api_client.post(
            "/valideur/fragments/analyze", files={"dataset": ("dataset.xlsx", content)}
        )
    assert response.status_code == 503


def test_upload_shows_quality_scores(api_client):
    service = {
        "id": "s1",
        "structure_id": "foo",
        "nom": "Aide aux démarches",
        "description": "a" * 250,
        "date_maj": "2026-01-01",
    }

    response = api_client.post(
        "/valideur/fragments/analyze",
        files={"services": _json_file("s.json", [service, {"id": "s2"}])},
    )

    assert response.status_code == 200
    text = _text(response)
    assert "Score de qualité" in text
    assert "calculé sur 1 service(s)" in text
    assert "Améliorations possibles" in text
    assert "Renseigner au moins un public." in text


def test_upload_without_valid_service_hides_quality_scores(api_client):
    response = api_client.post(
        "/valideur/fragments/analyze",
        files={"services": _json_file("s.json", [{"id": "s2"}])},
    )

    assert response.status_code == 200
    assert "Score de qualité" not in response.text


def test_upload_long_suggestion_lists_are_collapsed(api_client):
    services = [
        {
            "id": f"service-{i}",
            "structure_id": "foo",
            "nom": "Aide aux démarches",
            "description": "a" * 250,
            "date_maj": "2026-01-01",
        }
        for i in range(4)
    ]

    response = api_client.post(
        "/valideur/fragments/analyze",
        files={"services": _json_file("s.json", services)},
    )

    assert response.status_code == 200
    text = _text(response)
    assert "4 services" in text
    assert "Voir le détail" in text
    assert "service-3" in text

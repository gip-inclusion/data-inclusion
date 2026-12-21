from pathlib import Path
from typing import Annotated

import furl
import pydantic
from starlette.authentication import AuthCredentials, SimpleUser

import fastapi
from fastapi import staticfiles, templating

from data_inclusion.api.analytics.services import save_event
from data_inclusion.api.auth.services import verify_token
from data_inclusion.api.config import settings
from data_inclusion.api.core import db
from data_inclusion.api.decoupage_administratif.models import Commune
from data_inclusion.api.inclusion_data import parameters, services
from data_inclusion.api.utils import pagination
from data_inclusion.schema import v1

TEMPLATES_DIR = Path(__file__).parent / "templates"
STATIC_FILES_DIR = Path(__file__).parent / "static"

app = fastapi.FastAPI()
app.mount(
    path="/static",
    app=staticfiles.StaticFiles(directory=STATIC_FILES_DIR.resolve()),
    name="static",
)

templates = templating.Jinja2Templates(directory=TEMPLATES_DIR)


def thematiques_filter(
    thematiques: list[str] | None, selected_category: str | None = None
) -> list[str]:
    if not thematiques:
        return []

    def _category_from_prefix(prefix: str) -> str:
        for cat in v1.Categorie:
            if cat.value == prefix:
                return cat.label
        return prefix

    prefixes = set()
    for t in thematiques:
        if "--" in t:
            prefixes.add(t.split("--")[0])

    sorted_prefixes = sorted(prefixes)

    if selected_category and selected_category in sorted_prefixes:
        sorted_prefixes.remove(selected_category)
        sorted_prefixes = [selected_category] + sorted_prefixes

    result = []
    for p in sorted_prefixes[:3]:
        result.append(_category_from_prefix(p))

    return result


templates.env.filters["thematiques_filter"] = thematiques_filter


def validate_widget_token(request: fastapi.Request, token: str) -> str | None:
    payload = verify_token(token)
    if payload is None:
        raise fastapi.HTTPException(
            status_code=fastapi.status.HTTP_403_FORBIDDEN,
            detail="Invalid widget token.",
        )

    # support legacy widget tokens with allowed_origins
    allowed_hosts = [
        host.strip("*. ")  # remove leading *. from hostnames
        for host in (
            # keep support for legacy widget tokens with 'allowed_origins' key;
            # please note that the values were already hostnames.
            payload.get("allowed_hosts", []) + payload.get("allowed_origins", [])
        )
        if host and host.strip()
    ]
    if not allowed_hosts:
        raise fastapi.HTTPException(
            status_code=fastapi.status.HTTP_403_FORBIDDEN,
            detail="Widget access not configured for this token.",
        )

    # quick allow wildcard host ("*" was stripped to "")
    if "" in allowed_hosts:
        return payload.get("sub")

    req_origin = request.headers.get("origin") or request.headers.get("referer")
    if req_origin is None:
        request_url = str(request.url)
        req_origin = furl.furl(request_url).origin

    origin_host = furl.furl(req_origin).host
    widget_host = furl.furl(settings.BASE_URL).host

    if origin_host and (
        origin_host in ("localhost", "127.0.0.1")
        or origin_host == widget_host
        or any(
            origin_host == host or origin_host.endswith(f".{host}")
            for host in allowed_hosts
        )
    ):
        return payload.get("sub")

    raise fastapi.HTTPException(
        status_code=fastapi.status.HTTP_403_FORBIDDEN,
        detail="Origin not allowed for this token.",
    )


def get_results(
    db_session,
    size: int,
    score_qualite_minimum: float,
    publics: list[v1.Public] | None = None,
    thematiques: list[v1.Thematique] | None = None,
    page: int = 1,
    code_commune: str | None = None,
    sources: list[str] | None = None,
    include_remote_services: bool = False,
):
    params = parameters.SearchServicesQueryParams(
        code_commune=code_commune or None,
        thematiques=thematiques,
        publics=publics,
        score_qualite_minimum=score_qualite_minimum,
        exclure_doublons=True,
        sources=sources,
    )

    commune_instance = None
    if params.code_commune is not None:
        commune_instance = db_session.get(Commune, params.code_commune)
        if commune_instance is None:
            raise fastapi.HTTPException(
                status_code=fastapi.status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="This `code_commune` does not exist.",
            )

    query, mapping = services.search_services_query(
        params=params,
        include_soliguide=False,
        include_remote_services=include_remote_services or code_commune is None,
        commune_instance=commune_instance,
    )

    return pagination.paginate(
        db_session=db_session,
        query=query,
        size=size,
        page=page,
        mapping=mapping,
    )


def list_thematiques(categories: list[v1.Categorie]) -> list[v1.Thematique]:
    return sorted(
        t for t in v1.Thematique if any(t.value.startswith(c.value) for c in categories)
    )


@app.get(path="/")
def widget(
    request: fastapi.Request,
    background_tasks: fastapi.BackgroundTasks,
    token: Annotated[
        str,
        fastapi.Query(description="Token d'authentification du widget (obligatoire)"),
    ],
    display_form: Annotated[
        bool,
        fastapi.Query(description="Affiche ou masque le formulaire de recherche"),
    ] = True,
    display_communes_filter: Annotated[
        bool,
        fastapi.Query(description="Affiche ou masque le filtre par commune"),
    ] = True,
    display_categories_filter: Annotated[
        bool,
        fastapi.Query(
            description="Affiche ou masque le filtre par catégorie/thématique"
        ),
    ] = True,
    display_publics_filter: Annotated[
        bool,
        fastapi.Query(description="Affiche ou masque le filtre par public cible"),
    ] = True,
    display_pagination: Annotated[
        bool,
        fastapi.Query(description="Affiche ou masque les contrôles de pagination"),
    ] = True,
    code_commune: Annotated[
        v1.CodeCommune | None,
        # the search form submits an empty value when no commune is selected
        pydantic.BeforeValidator(lambda value: value or None),
        fastapi.Query(
            description="Code INSEE de la commune pour pré-filtrer les résultats"
        ),
    ] = None,
    categories: Annotated[
        list[v1.Categorie] | None,
        fastapi.Query(description="Catégories pour pré-filtrer les résultats"),
    ] = None,
    thematiques: Annotated[
        list[v1.Thematique] | None,
        fastapi.Query(
            description="Thématiques pour pré-filtrer. "
            "Si fourni, les catégories sont ignorées et le filtre catégories"
            " est masqué."
        ),
    ] = None,
    publics: Annotated[
        list[v1.Public] | None,
        fastapi.Query(
            description="Publics cibles pour pré-filtrer les résultats",
        ),
    ] = None,
    score_qualite_minimum: Annotated[
        float,
        fastapi.Query(
            description="Score de qualité minimum des services (0 à 1)",
        ),
    ] = 0.8,
    sources: Annotated[
        list[str] | None,
        fastapi.Query(
            description="Liste blanche d'identifiants de sources à inclure",
        ),
    ] = None,
    include_remote_services: Annotated[
        bool,
        fastapi.Query(
            description="Inclure les services en ligne (sans commune associée)"
        ),
    ] = False,
    size: Annotated[
        int,
        fastapi.Query(
            description="Nombre de services par page. "
            "Ignoré si x et y sont définis (la grille x*y est alors utilisée)."
        ),
    ] = 5,
    x: Annotated[
        int | None,
        fastapi.Query(description="Nombre de colonnes de résultats"),
    ] = None,
    y: Annotated[
        int | None,
        fastapi.Query(description="Nombre de lignes de résultats"),
    ] = None,
    hx_request: Annotated[bool, fastapi.Header()] = False,
    page: Annotated[int, pydantic.Field(ge=1)] = 1,
    db_session=fastapi.Depends(db.get_session),
) -> fastapi.responses.HTMLResponse:
    if settings.TOKEN_ENABLED:
        token_sub = validate_widget_token(request=request, token=token)
    else:
        token_sub = "test_user"
    request.scope["user"] = SimpleUser(username=token_sub)
    request.scope["auth"] = AuthCredentials(scopes=["widget"])

    commune_instance = None
    if code_commune:
        commune_instance = db_session.get(Commune, code_commune)

    if thematiques:
        display_categories_filter = False
        thematiques_for_query = thematiques
    else:
        thematiques_for_query = list_thematiques(categories) if categories else None

    grid_mode = x is not None and y is not None
    effective_size = x * y if grid_mode else size
    results = get_results(
        db_session=db_session,
        page=page,
        code_commune=code_commune,
        publics=publics,
        thematiques=thematiques_for_query,
        score_qualite_minimum=score_qualite_minimum,
        size=effective_size,
        sources=sources,
        include_remote_services=include_remote_services,
    )

    params = parameters.SearchServicesQueryParams(
        code_commune=code_commune or None,
        thematiques=thematiques_for_query,
        publics=publics,
        score_qualite_minimum=score_qualite_minimum,
        exclure_doublons=True,
        sources=sources,
    )
    background_tasks.add_task(
        save_event,
        request=request,
        params=params,
        db_session=db_session,
        first_results_page=results,
    )

    current_url = str(request.url.remove_query_params("token"))

    commune_label = None
    if commune_instance is not None:
        commune_label = commune_instance.nom

    if hx_request:
        return templates.TemplateResponse(
            request=request,
            name="fragments/results.html",
            context={
                "request": request,
                "token": token,
                "token_sub": token_sub,
                "current_url": current_url,
                "schema_publics": v1.Public,
                "query_params_categories": categories,
                "commune_label": commune_label,
                "results": results["items"],
                "page": results["page"],
                "pages": results["pages"],
                "x": x,
                "inline_mode": not grid_mode,
                "display_pagination": display_pagination,
            },
        )

    return templates.TemplateResponse(
        request=request,
        name="widget.html",
        context={
            "request": request,
            "token": token,
            "token_sub": token_sub,
            "token_enabled": settings.TOKEN_ENABLED,
            "current_url": current_url,
            "schema_categories": v1.Categorie,
            "schema_publics": v1.Public,
            "query_params_commune_code": code_commune,
            "query_params_commune_label": commune_label,
            "commune_label": commune_label,
            "query_params_publics": publics,
            "query_params_categories": categories,
            "query_params_size": size,
            "query_params_x": x,
            "query_params_y": y,
            "query_params_score_qualite_minimum": score_qualite_minimum,
            "query_params_display_form": display_form,
            "query_params_display_communes_filter": display_communes_filter,
            "query_params_display_categories_filter": display_categories_filter,
            "query_params_display_publics_filter": display_publics_filter,
            "query_params_display_pagination": display_pagination,
            "query_params_sources": sources,
            "query_params_thematiques": thematiques,
            "query_params_include_remote_services": include_remote_services,
            "results": results["items"],
            "display_form": display_form,
            "display_communes_filter": display_communes_filter,
            "display_categories_filter": display_categories_filter,
            "display_publics_filter": display_publics_filter,
            "page": results["page"],
            "pages": results["pages"],
            "x": x,
            "inline_mode": not grid_mode,
            "display_pagination": display_pagination,
        },
    )


@app.get(path="/example")
def widget_example(
    request: fastapi.Request,
) -> fastapi.responses.HTMLResponse:
    return templates.TemplateResponse(
        request=request,
        name="example.html",
    )

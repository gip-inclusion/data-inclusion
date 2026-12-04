import hashlib
import json
import re
import textwrap
from typing import Annotated, Literal, TypedDict

import anthropic
import mlflow
from anthropic.types import Message
from anthropic.types.message_create_params import MessageCreateParamsNonStreaming
from anthropic.types.messages.batch_create_params import Request
from pydantic import BaseModel, Field, ValidationError, model_validator

from data_inclusion.pipeline.dags.extract_publics import constants

LEXIQUE = {
    "AAH": "Allocation aux Adultes Handicapés",
    "ASS": "Allocation de Solidarité Spécifique",
    "ASE": "Aide Sociale à l'Enfance",
    "CIR": "Contrat d'Intégration Républicaine",
    "CSP": "Contrat de Sécurisation Professionnelle",
    "CUI": "Contrat Unique d'Insertion",
    "DELD": "Demandeur d'Emploi Longue Durée",
    "RQTH": "Reconnaissance de la Qualité de Travailleur Handicapé",
    "RSA": "Revenu de Solidarité Active",
    "SDF": "Sans Domicile Fixe",
    "QPV": "Quartier Prioritaire de la Ville",
    "ZRR": "Zone de Revitalisation Rurale",
}


class TrancheAge(BaseModel):
    min: Annotated[int | None, Field(title="Âge minimum (inclusif)")] = None
    max: Annotated[int | None, Field(title="Âge maximum (inclusif)")] = None

    @model_validator(mode="after")
    def check_min_max(self):
        if self.min is not None and self.max is not None and self.min > self.max:
            raise ValueError("min cannot be greater than max")
        return self


class Profil(BaseModel):
    age: Annotated[
        Literal["jeune"] | Literal["senior"] | TrancheAge | None,
        Field(description="Privilégier une tranche d'âge si possible"),
    ] = None

    genre: Literal["homme"] | Literal["femme"] | None = None

    activite: (
        Literal["etudiant"]
        | Literal["apprenti"]
        | Literal["alternant"]
        | Literal["actif"]
        | Literal["retraite"]
        | Literal["demandeur-emploi"]
        | None
    ) = None

    allocation: Annotated[
        Annotated[Literal["minima-sociaux"], Field(title=LEXIQUE["RSA"])]
        | Annotated[Literal["aah"], Field(title=LEXIQUE["AAH"])]
        | Annotated[Literal["ass"], Field(title=LEXIQUE["ASS"])]
        | Annotated[Literal["rsa"], Field(title=LEXIQUE["RSA"])]
        | None,
        Field(
            description=textwrap.dedent("""\
            Préciser les allocations si possibles,
            sinon indiquer simplement 'minima-sociaux'.
            """)
        ),
    ] = None

    statut_administratif: (
        Literal["etranger"] | Literal["demandeur-asile"] | Literal["refugie"] | None
    ) = None

    lieu_residence: (
        Annotated[Literal["qpv"], Field(title=LEXIQUE["QPV"])]
        | Annotated[Literal["zrr"], Field(title=LEXIQUE["ZRR"])]
        | Annotated[Literal["sdf"], Field(title=LEXIQUE["SDF"])]
        | Annotated[str, Field(description="Lieu(x) de résidence")]
        | None
    ) = None

    # TODO: refine these fields
    handicap: bool | None = None
    famille: bool | None = None
    adherent: bool | None = None
    malade: bool | None = None
    aidant: bool | None = None
    precarite: bool | None = None
    autre: Annotated[
        str | None,
        Field(
            description=textwrap.dedent("""\
                À utiliser en dernier recours si aucun
                autre champ ne semble correspondre.

                Mettre l'extrait concerné.
            """)
        ),
    ] = None


class Extraction(BaseModel):
    profils: Annotated[
        list[Profil],
        Field(description="Liste vide si la description ne précise aucun profil"),
    ]


class Exemple(TypedDict):
    description: str
    extraction: Extraction


EXEMPLES = {
    r"\bou\b": Exemple(
        description="Bénéficiaire des minimas sociaux ou alternant de moins de 30 ans",
        extraction=Extraction(
            profils=[
                Profil(allocation="minima-sociaux"),
                Profil(age=TrancheAge(max=29), activite="alternant"),
            ]
        ),
    ),
    r"\b(commun|habitant)": Exemple(
        description="Habitants de la commune de Lens",
        extraction=Extraction(
            profils=[
                Profil(lieu_residence="Lens"),
            ]
        ),
    ),
}


SYSTEM_PROMPT = """\
Tu es un assistant qui aide à extraire des informations sur le profil des bénéficiaires
éligibles à un service rendu par une structure.

Tu reçois une description du public éligible. La description peut contenir plusieurs profils.

Ton rôle est d'extraire autant de profils que nécessaire.

Règles à respecter:
- n'extraire que les informations présentes dans la description
- bien distinguer chaque profil possible
- ne renvoyer aucun profil si la description n'en précise pas
"""  # noqa: E501

USER_MESSAGES = [
    "Description: {input}",
    "Lexique: {lexique}",
    "Exemple: {exemple}",
]


def const_to_enum(schema):
    # `anthropic.transform_schema` keeps `enum` but drops `const`,
    # which pydantic generates for single value literals
    if isinstance(schema, list):
        return [const_to_enum(item) for item in schema]
    if isinstance(schema, dict):
        schema = {key: const_to_enum(value) for key, value in schema.items()}
        if "const" in schema:
            schema["enum"] = [schema.pop("const")]
    return schema


OUTPUT_SCHEMA = anthropic.transform_schema(
    const_to_enum(Extraction.model_json_schema())
)

# identifies everything sent to the model besides the input and the model itself
PROMPT_HASH = hashlib.sha256(
    json.dumps(
        {
            "system": SYSTEM_PROMPT,
            "messages": USER_MESSAGES,
            "lexique": LEXIQUE,
            "exemples": EXEMPLES,
            "schema": OUTPUT_SCHEMA,
        },
        default=lambda value: value.model_dump(),
        sort_keys=True,
    ).encode()
).hexdigest()[:16]


def input_key(input: str) -> str:
    """Identify an input within a batch (custom_id), where results come unordered."""
    return hashlib.sha256(input.encode()).hexdigest()[:32]


class Profiler:
    def __init__(
        self,
        model: str | None = None,
        client: anthropic.Anthropic | None = None,
    ):
        self.client = client or anthropic.Anthropic(max_retries=5)
        self.model = model or constants.DEFAULT_MODEL

    def params(self, input: str) -> MessageCreateParamsNonStreaming:
        """Request shared by the sync and the batch extractions."""
        lexique = self.lexique(input=input)
        exemple = self.exemple(input=input)

        return MessageCreateParamsNonStreaming(
            model=self.model,
            max_tokens=constants.MAX_TOKENS,
            system=SYSTEM_PROMPT,
            messages=[
                {
                    "role": "user",
                    "content": message.format(
                        input=input,
                        lexique=lexique,
                        exemple=exemple,
                    ),
                }
                for message in USER_MESSAGES
            ],
            output_config={
                "format": {
                    "type": "json_schema",
                    "schema": OUTPUT_SCHEMA,
                }
            },
        )

    def parse(self, message: Message) -> Extraction | None:
        if message.stop_reason != "end_turn":
            print(f"Extraction stopped early: {message.stop_reason}")
            return None

        text = next(
            (block.text for block in message.content if block.type == "text"),
            None,
        )
        if text is None:
            return None

        try:
            return Extraction.model_validate_json(text)
        except ValidationError as error:
            print(f"Invalid extraction: {error.error_count()} validation error(s)")
            return None

    def extract(self, input: str) -> Extraction | None:
        message = self.client.messages.create(**self.params(input=input))

        return self.parse(message=message)

    def submit(self, inputs: list[str]) -> str:
        """Create a message batch extracting the given inputs and return its id."""
        batch = self.client.messages.batches.create(
            requests=[
                Request(
                    custom_id=input_key(input=input), params=self.params(input=input)
                )
                for input in inputs
            ]
        )
        print(f"Batch {batch.id} created with {len(inputs)} requests")

        return batch.id

    def collect(
        self,
        batch_id: str,
        inputs: list[str],
    ) -> dict[str, Extraction | None]:
        """Return the extractions of an ended batch, for the inputs it contains.

        Results only carry the custom_id of their request, so the inputs are needed
        to tell which result belongs to which input. Inputs without a usable result
        (error, expiry, invalid output) map to None.
        """
        batch = self.client.messages.batches.retrieve(message_batch_id=batch_id)
        if batch.processing_status != "ended":
            raise RuntimeError(f"Batch {batch_id} is still {batch.processing_status}")

        print(f"Batch {batch.id} ended: {batch.request_counts}")

        inputs_by_key = {input_key(input=input): input for input in inputs}

        extractions: dict[str, Extraction | None] = {}
        for response in self.client.messages.batches.results(message_batch_id=batch_id):
            if response.custom_id not in inputs_by_key:
                continue

            input = inputs_by_key[response.custom_id]
            extractions[input] = (
                self.parse(message=response.result.message)
                if response.result.type == "succeeded"
                else None
            )

        return extractions

    def exemple(self, input: str) -> list[Exemple] | None:
        return [
            exemple
            for pattern, exemple in EXEMPLES.items()
            if re.search(pattern, input, flags=re.IGNORECASE)
        ]

    def lexique(self, input: str) -> dict:
        return {
            key: value
            for key, value in LEXIQUE.items()
            if re.search(rf"\b{key}\b", input, flags=re.IGNORECASE)
        }


def extract(input: str) -> dict | None:

    # TODO: log prompt

    @mlflow.trace
    def _extract(input: str) -> Extraction | None:
        profiler = Profiler()

        return profiler.extract(input=input)

    extraction = _extract(input=input)

    if extraction is None:
        return None

    return extraction.model_dump(exclude_none=True)


def submit(inputs: list[str]) -> str:
    return Profiler().submit(inputs=inputs)


def collect(batch_id: str, inputs: list[str]) -> dict[str, dict | None]:
    extractions = Profiler().collect(batch_id=batch_id, inputs=inputs)

    # one trace per input, as in `extract`, so that runs keep feeding the eval dataset
    @mlflow.trace
    def _extract(input: str) -> Extraction | None:
        return extractions[input]

    return {
        input: extraction.model_dump(exclude_none=True)
        if (extraction := _extract(input=input)) is not None
        else None
        for input in extractions
    }


if __name__ == "__main__":
    import sys

    profiler = Profiler()
    extraction = profiler.extract(input=" ".join(sys.argv[1:]))
    if extraction is not None:
        print(extraction.model_dump_json(indent=2, exclude_none=True))

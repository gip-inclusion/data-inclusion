import anthropic
import pytest
from anthropic.types import Message

from data_inclusion.pipeline.dags.extract_publics.extraction import (
    EXEMPLES,
    Extraction,
    Profil,
    Profiler,
    TrancheAge,
)


def test_params():
    profiler = Profiler(client=anthropic.Anthropic(api_key="unused"))

    params = profiler.params(input="Beneficiaire du RSA ou + 30 ans")

    assert "temperature" not in params
    assert params["output_config"]["format"]["type"] == "json_schema"
    schema = params["output_config"]["format"]["schema"]
    assert "profils" in schema["properties"]
    # literal values must stay enforced by the api
    assert schema["$defs"]["Profil"]["properties"]["genre"]["anyOf"] == [
        {"type": "string", "enum": ["homme"]},
        {"type": "string", "enum": ["femme"]},
        {"type": "null"},
    ]
    assert [message["content"] for message in params["messages"]] == [
        "Description: Beneficiaire du RSA ou + 30 ans",
        "Lexique: {'RSA': 'Revenu de Solidarité Active'}",
        f"Exemple: {[EXEMPLES[r'\bou\b']]}",
    ]


@pytest.mark.parametrize(
    ("stop_reason", "text", "expected_output"),
    [
        (
            "end_turn",
            '{"profils": [{"allocation": "rsa"}]}',
            Extraction(profils=[Profil(allocation="rsa")]),
        ),
        # inconsistent age range
        ("end_turn", '{"profils": [{"age": {"min": 30, "max": 18}}]}', None),
        # truncated output
        ("max_tokens", '{"profils": [{"allocation": "rsa"}', None),
        ("refusal", "", None),
    ],
)
def test_parse(stop_reason: str, text: str, expected_output: Extraction | None):
    profiler = Profiler(client=anthropic.Anthropic(api_key="unused"))

    message = Message.model_validate(
        {
            "id": "msg_test",
            "type": "message",
            "role": "assistant",
            "model": "claude-haiku-4-5",
            "content": [{"type": "text", "text": text}],
            "stop_reason": stop_reason,
            "usage": {"input_tokens": 1, "output_tokens": 1},
        }
    )

    assert profiler.parse(message=message) == expected_output


@pytest.mark.integration
@pytest.mark.parametrize(
    ("input", "expected_output"),
    [
        (
            "Possibilite d entree en formation jusqu a 30 ans",
            Extraction(profils=[Profil(age=TrancheAge(max=30))]),
        ),
        (
            "Beneficiaire du RSA ou + 30 ans",
            Extraction(
                profils=[
                    Profil(allocation="rsa"),
                    Profil(age=TrancheAge(min=30)),
                ]
            ),
        ),
        (
            "Pour les personnes rattachées au territoire communal de Bouillargues",
            Extraction(
                profils=[
                    Profil(lieu_residence="Bouillargues"),
                ]
            ),
        ),
    ],
)
def test_extraction(
    input: str,
    expected_output: Extraction,
):
    profiler = Profiler()
    assert profiler.extract(input) == expected_output

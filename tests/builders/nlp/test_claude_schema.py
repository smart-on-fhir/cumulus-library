"""Tests for making study schemas acceptable to Claude's structured outputs"""

import copy
import enum

import pydantic
import pytest

from cumulus_library.builders.nlp import providers


class Severity(enum.StrEnum):
    MILD = "MILD"
    SEVERE = "SEVERE"


class Finding(pydantic.BaseModel):
    score: int = pydantic.Field(ge=0, le=3, description="Severity score")
    percent: float | None = pydantic.Field(default=None, ge=0.0, le=100.0)
    severity: Severity
    spans: list[str]


class Annotation(pydantic.BaseModel):
    finding: Finding
    extras: dict[str, str]


def test_transforms_a_pydantic_model():
    schema = providers.transform_schema(Annotation)

    assert schema["additionalProperties"] is False
    finding = schema["$defs"]["Finding"]
    assert finding["additionalProperties"] is False

    # A small integer range becomes an enforced enum
    assert finding["properties"]["score"] == {
        "description": "Severity score",
        "enum": [0, 1, 2, 3],
        "title": "Score",
        "type": "integer",
    }
    # A float range can't be listed out, so it becomes a hint (inside the anyOf branch)
    assert finding["properties"]["percent"]["anyOf"][0] == {
        "description": "{minimum: 0.0, maximum: 100.0}",
        "type": "number",
    }
    # A free-form dict is closed off, as the SDKs do
    assert schema["properties"]["extras"]["additionalProperties"] is False


def test_does_not_modify_the_input():
    original = Annotation.model_json_schema()
    pristine = copy.deepcopy(original)
    providers.transform_schema(original)
    assert original == pristine


@pytest.mark.parametrize(
    "node,expected",
    [
        # Ranges: small and bounded becomes an enum. Anything else becomes a hint.
        (
            {"type": "integer", "minimum": 1, "maximum": 20},
            {"type": "integer", "enum": list(range(1, 21))},
        ),
        (
            {"type": "integer", "minimum": 0, "maximum": 20},
            {"type": "integer", "description": "{minimum: 0, maximum: 20}"},
        ),
        (
            {"type": "integer", "minimum": 0},
            {"type": "integer", "description": "{minimum: 0}"},
        ),
        (
            {"type": "integer", "minimum": 0, "maximum": 3, "exclusiveMaximum": 3},
            {"type": "integer", "description": "{minimum: 0, maximum: 3, exclusiveMaximum: 3}"},
        ),
        (
            {"type": "integer", "minimum": 3, "maximum": 0},  # an impossible range
            {"type": "integer", "description": "{minimum: 3, maximum: 0}"},
        ),
        (
            {"type": "integer", "enum": [1, 5], "minimum": 0, "maximum": 9},
            {"type": "integer", "enum": [1, 5], "description": "{minimum: 0, maximum: 9}"},
        ),
        # Hints are appended to an existing description
        (
            {"type": "string", "maxLength": 40, "description": "A name."},
            {"type": "string", "description": "A name.\n\n{maxLength: 40}"},
        ),
        # minItems: only 0 and 1 are supported
        (
            {"type": "array", "items": {"type": "string"}, "minItems": 1},
            {"type": "array", "items": {"type": "string"}, "minItems": 1},
        ),
        (
            {"type": "array", "items": {"type": "string"}, "minItems": 2, "maxItems": 4},
            {
                "type": "array",
                "items": {"type": "string"},
                "description": "{maxItems: 4, minItems: 2}",
            },
        ),
        # Formats
        ({"type": "string", "format": "date"}, {"type": "string", "format": "date"}),
        (
            {"type": "string", "format": "iso-week"},
            {"type": "string", "description": '{format: "iso-week"}'},
        ),
        # Patterns: simple ones stay, lookaround/backreferences/word boundaries don't
        (
            {"type": "string", "pattern": r"^\d{4}-\d{2}-\d{2}$"},
            {"type": "string", "pattern": r"^\d{4}-\d{2}-\d{2}$"},
        ),
        (
            {"type": "string", "pattern": r"C:\\bin"},  # an escaped backslash, not \b
            {"type": "string", "pattern": r"C:\\bin"},
        ),
        (
            {"type": "string", "pattern": r"^(?!N/A)"},
            {"type": "string", "description": '{pattern: "^(?!N/A)"}'},
        ),
        (
            {"type": "string", "pattern": r"\bword\b"},
            {"type": "string", "description": '{pattern: "\\\\bword\\\\b"}'},
        ),
        # oneOf becomes anyOf, and Pydantic's discriminator goes with it
        (
            {"oneOf": [{"type": "string"}, {"type": "integer"}], "discriminator": {"x": "y"}},
            {"anyOf": [{"type": "string"}, {"type": "integer"}]},
        ),
    ],
)
def test_transforms_a_node(node, expected):
    assert providers.transform_schema(node) == expected


def test_walks_only_subschemas():
    """A property *named* like a keyword, or a default value, is left alone."""
    schema = {
        "type": "object",
        "properties": {
            "minimum": {"type": "integer", "default": {"maximum": 1}},
            "items": {
                "type": "array",
                "items": {"type": "object", "properties": {"n": {"type": "number", "maximum": 1}}},
            },
        },
        "patternProperties": {"^x": {"type": "string", "minLength": 1}},
        "not": {"type": "null", "multipleOf": 2},
        "allOf": [{"$ref": "#/definitions/Thing"}],
        "definitions": {"Thing": {"properties": {}}},
    }
    assert providers.transform_schema(schema) == {
        "type": "object",
        "additionalProperties": False,
        "properties": {
            "minimum": {"type": "integer", "default": {"maximum": 1}},
            "items": {
                "type": "array",
                "items": {
                    "type": "object",
                    "additionalProperties": False,
                    "properties": {"n": {"type": "number", "description": "{maximum: 1}"}},
                },
            },
        },
        "patternProperties": {"^x": {"type": "string", "description": "{minLength: 1}"}},
        "not": {"type": "null", "description": "{multipleOf: 2}"},
        "allOf": [{"$ref": "#/definitions/Thing"}],
        "definitions": {"Thing": {"properties": {}, "additionalProperties": False}},
    }


def _object(optional: int, unions: int = 0) -> dict:
    union_names = [f"union_{i}" for i in range(unions)]
    properties = {f"opt_{i}": {"type": "string"} for i in range(optional)}
    properties |= {name: {"type": ["string", "null"]} for name in union_names}
    return {"type": "object", "properties": properties, "required": union_names}


@pytest.mark.parametrize(
    "schema,reason",
    [
        (_object(12, unions=16), None),
        (_object(13), "an object with 13 optional properties, over the limit of 12"),
        (_object(0, unions=17), "17 properties with union types, over the limit of 16"),
        (
            # 5 optional objects, holding 5 optional properties each
            {"type": "object", "properties": {f"o{i}": _object(5) for i in range(5)}},
            "30 optional properties, over the limit of 24",
        ),
        # A shared definition counts once, however often it's used
        (
            {
                "type": "object",
                "properties": {f"o{i}": {"$ref": "#/$defs/Thing"} for i in range(5)},
                "required": [f"o{i}" for i in range(5)],
                "$defs": {"Thing": _object(12, unions=10)},
            },
            None,
        ),
        # Objects inside an array count too
        (
            {
                "type": "object",
                "properties": {"mentions": {"type": "array", "items": _object(13)}},
                "required": ["mentions"],
            },
            "an object with 13 optional properties, over the limit of 12",
        ),
        # anyOf counts as a union too
        (
            {
                "type": "object",
                "properties": {f"a{i}": {"anyOf": [{"type": "string"}]} for i in range(17)},
                "required": [f"a{i}" for i in range(17)],
            },
            "17 properties with union types, over the limit of 16",
        ),
    ],
)
def test_check_limits(schema, reason):
    assert providers.claude_schema.check_limits(schema) == reason

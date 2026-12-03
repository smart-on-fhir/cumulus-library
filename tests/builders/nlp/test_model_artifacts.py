"""Tests for model_artifacts, beyond what the IBD parity fixtures exercise"""

import enum
from typing import Any

import pydantic
import pytest

from cumulus_library.builders import nlp


def summary_body(model: type[pydantic.BaseModel]) -> list[str]:
    """The summary's lines after the `model = "..."` header"""
    return nlp.render_model_summary(model).split("\n")[1:]


@pytest.mark.parametrize(
    ("field", "expected"),
    [
        (pydantic.Field(ge=0), "Integer number 0 or greater"),
        (pydantic.Field(le=12), "Integer number 12 or less"),
        (pydantic.Field(gt=0, lt=5), "Integer number between 0 and 5 (exclusive)"),
        (pydantic.Field(gt=0, le=10), "Integer number greater than 0 and 10 or less"),
        (pydantic.Field(ge=1, lt=10), "Integer number 1 or greater and less than 10"),
        # A constraint without bounds is ignored
        (pydantic.Field(multiple_of=2), "Integer number"),
    ],
)
def test_integer_bounds(field, expected):
    model = pydantic.create_model("M", n=(int, field))
    assert summary_body(model) == [f"n = {expected}"]


def test_float_bounds_and_optional():
    model = pydantic.create_model("M", x=(float | None, pydantic.Field(None, ge=0.5, le=1.5)))
    assert summary_body(model) == [
        "x = Optional mention of [Decimal number between 0.5 and 1.5 (inclusive)]"
    ]


def test_list_bounds_are_not_pushed_onto_elements():
    model = pydantic.create_model("M", xs=(list[int], pydantic.Field(min_length=1)))
    assert summary_body(model) == ["xs = A list of [Integer number]"]


@pytest.mark.parametrize(
    ("annotation", "expected"),
    [
        # A bare list has no element type to report, so it renders as the class name
        (list, "list"),
        (list[Any], "A list of [Any]"),
        (bool, "True or False"),
        (bytes, "bytes"),
        # A union that isn't Optional keeps Python's own spelling
        (int | str, "int | str"),
        (Any, "Any"),
    ],
)
def test_other_types(annotation, expected):
    model = pydantic.create_model("M", f=(annotation, ...))
    assert summary_body(model) == [f"f = {expected}"]


def test_nested_models_descriptions_and_enums():
    class Color(enum.StrEnum):
        RED = "RED"
        NONE_OF_THE_ABOVE = nlp.NONE_OF_THE_ABOVE

    class Leaf(nlp.SpanAugmentedMention):
        color: Color = pydantic.Field(description="The color")

    class Root(pydantic.BaseModel):
        one: Leaf | None = None
        many: list[Leaf]

    assert nlp.render_model_summary(Root, indent="  ").split("\n") == [
        'model = "Root"',
        "one:",
        "  color = Color (Choice Value)",
        "    # The color",
        "    # Possible Values:",
        "    #   - RED",
        "    #   - NONE_OF_THE_ABOVE",
        "",
        "",
        "many: A (possibly empty) list of Leaf instances, which contain:",
        "  color = Color (Choice Value)",
        "    # The color",
        "    # Possible Values:",
        "    #   - RED",
        "    #   - NONE_OF_THE_ABOVE",
        "",
        "",
    ]


def test_span_fields_are_only_hidden_on_span_augmented_models():
    # Only one of the two span fields, so this isn't a span-augmented mention: keep it
    model = pydantic.create_model("M", spans=(list[str], ...))
    assert summary_body(model) == ["spans = A list of [Plaintext string]"]


def test_stale_check_ignores_line_ending_style(tmp_path):
    """A checkout with CRLF line endings (git autocrlf on Windows) is still current"""
    model = pydantic.create_model("M", n=(int, ...))
    path = tmp_path / "summary.txt"
    path.write_bytes(nlp.render_model_summary(model).replace("\n", "\r\n").encode())
    # Make sure the test isn't vacuous: the summary has lines to end
    assert b"\r\n" in path.read_bytes()

    assert nlp.stale_artifacts(summary_map={path: model}) == []


def test_write_artifacts_accepts_str_paths_and_none(tmp_path):
    path = str(tmp_path / "schema.json")
    assert nlp.write_artifacts(schema_map={path: nlp.SpanAugmentedMention}, summary_map=None) == [
        tmp_path / "schema.json"
    ]
    assert nlp.write_artifacts() == []
    assert nlp.stale_artifacts() == []

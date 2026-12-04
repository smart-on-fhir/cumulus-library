"""
Generates the files a study derives from its Pydantic response models, and checks they're current.

Today, studies generate the following from the study's Pydantic models:

- a JSON schema: the file an NLP workflow's `response_schema` points at (see `render_json_schema`)
- a model summary: a plain-text outline of the same model for humans, with readable types,
  numeric bounds, descriptions and enum choices (see `render_model_summary`)

Intended usage: a study declares {file path: model} maps once, calls
`write_artifacts(schema_map=..., summary_map=...)` from its generate script, and has a test
assert `stale_artifacts(schema_map=..., summary_map=...) == []`, so CI fails when a model is
edited without regenerating its files.

For example, this model:

    class Severity(enum.StrEnum):
        MILD = "MILD"
        SEVERE = "SEVERE"

    class PainMention(SpanAugmentedMention):
        score: int | None = pydantic.Field(None, ge=0, le=10, description="Pain score, if stated")
        severity: Severity

renders to this summary (`has_mention` and `spans` are hidden on span-augmented models for brevity):

    model = "PainMention"
    score = Optional mention of [Integer number between 0 and 10 (inclusive)]
        # Pain score, if stated
    severity = Severity (Choice Value)
        # Possible Values:
        #   - MILD
        #   - SEVERE

See "Generating schema and summary files from your models" in docs/workflows/nlp-tables.md for more.
"""

import enum
import json
import pathlib
from collections.abc import Callable, Mapping
from types import UnionType
from typing import Any, Union, get_args, get_origin

import pydantic

from cumulus_library.builders.nlp import pydantic_primitives

# The fields every span-augmented mention carries. They're bookkeeping for the NLP driver rather
# than something a reader of the summary needs, so they're left out of it.
_SPAN_FIELDS = {pydantic_primitives.HAS_MENTION_FIELD, pydantic_primitives.SPANS_FIELD}

# All models are subclasses of pydantic.BaseModel
ModelType = type[pydantic.BaseModel]
# The type of the mapping from file path to model that `write_artifacts` and `stale_artifacts`
ArtifactMap = Mapping[pathlib.Path | str, ModelType]


def render_json_schema(model: ModelType) -> str:
    """
    The model's JSON schema, as written to the file a `response_schema` points at
    """
    return json.dumps(model.model_json_schema(), indent=2)


def render_model_summary(model: ModelType, indent: int = 4) -> str:
    """
    A plain-text outline of the model: one line per field with a readable type, followed by
    the field's description and any enum choices as indented comments. Nested models are
    expanded in place.

    `indent` is the number of spaces per nesting level, as in `json.dumps`.
    """
    lines = [f'model = "{model.__name__}"']
    lines += _render_model_fields(model, 0, " " * indent)
    return "\n".join(lines)


def write_artifacts(
    *, schema_map: ArtifactMap | None = None, summary_map: ArtifactMap | None = None
) -> list[pathlib.Path]:
    """
    Writes each JSON schema and model summary to its path, returning the paths written.

    :param schema_map: {JSON schema file path: the model it's generated from}
    :param summary_map: {model summary file path: the model it's generated from}
    """
    written = []
    for path, text in _render_all(schema_map, summary_map).items():
        # Write `\n` as-is on every platform, so a regeneration on Windows doesn't churn the files
        path.write_text(text, encoding="utf8", newline="")
        written.append(path)
    return written


def stale_artifacts(
    *, schema_map: ArtifactMap | None = None, summary_map: ArtifactMap | None = None
) -> list[pathlib.Path]:
    """
    The paths whose file is missing or differs from what its model renders to now.

    An empty list means every artifact is current. Line endings are normalized on read, so a
    checkout with CRLF line endings still compares equal.

    :param schema_map: {JSON schema file path: the model it's generated from}
    :param summary_map: {model summary file path: the model it's generated from}
    """
    stale = []
    for path, text in _render_all(schema_map, summary_map).items():
        if not path.is_file() or path.read_text(encoding="utf8") != text:
            stale.append(path)
    return stale


def _render_all(
    schema_map: ArtifactMap | None, summary_map: ArtifactMap | None
) -> dict[pathlib.Path, str]:
    """
    Render all the artifacts in both maps, returning {path: rendered text} for each.
    """
    renderers: list[tuple[ArtifactMap | None, Callable[[ModelType], str]]] = [
        (schema_map, render_json_schema),
        (summary_map, render_model_summary),
    ]
    rendered = {}
    for artifact_map, render in renderers:
        for path, model in (artifact_map or {}).items():
            rendered[pathlib.Path(path)] = render(model)
    return rendered


def _is_model_type(candidate: Any) -> bool:
    """
    True if the candidate is a subclass of pydantic.BaseModel, else False.
    """
    return isinstance(candidate, type) and issubclass(candidate, pydantic.BaseModel)


def _unwrap_optional(maybe_optional: Any) -> tuple[Any, bool]:
    """
    Returns (inner_type, True) for Optional[T] (a union of exactly T and None), else
    (maybe_optional, False). Handles both the typing.Optional and the new UnionType (|) syntax.
    """
    if get_origin(maybe_optional) in (Union, UnionType):
        args = get_args(maybe_optional)
        if len(args) == 2 and type(None) in args:
            other = args[0] if args[1] is type(None) else args[1]
            return other, True
    return maybe_optional, False


def _extract_model_type(field_annotation: Any) -> tuple[ModelType | None, bool]:
    """
    The BaseModel inside a field's annotation, unwrapping Optional and one level of list.
    Returns (model_type, is_list), or (None, False) when the annotation holds no model.
    """
    base, _ = _unwrap_optional(field_annotation)
    if get_origin(base) is list:
        args = get_args(base)
        if args and _is_model_type(args[0]):
            return args[0], True
    if _is_model_type(base):
        return base, False
    return None, False


def _extract_enum_type(field_annotation: Any) -> type[enum.Enum] | None:
    """
    The Enum inside a field's annotation, unwrapping Optional. Returns None when the annotation
    holds no Enum.
    """
    base, _ = _unwrap_optional(field_annotation)
    if isinstance(base, type) and issubclass(base, enum.Enum):
        return base
    return None


def _bounds_to_string(metadata: Any) -> str:
    """
    Render numeric bound constraints as a human readable phrase, or "" if there are none.

    Pydantic keeps Field(ge=..., le=...) constraints in FieldInfo.metadata as annotated_types
    objects rather than on the annotation itself, so they have to be supplied separately from
    the type. Examples:

        ge=0, le=3   -> "between 0 and 3 (inclusive)"
        ge=0         -> "0 or greater"
        le=12        -> "12 or less"
        gt=0, le=10  -> "greater than 0 and 10 or less"
    """
    # Read the bound off whichever attribute the constraint exposes rather than matching on
    # its class: that covers the separate Ge/Le/Gt/Lt objects Field(ge=..., le=...) produces
    # and a combined Interval alike, while constraints such as MultipleOf or MinLen carry none
    # of these attributes and are skipped.
    bounds = {}
    for constraint in metadata:
        for kind in ("ge", "gt", "le", "lt"):
            value = getattr(constraint, kind, None)
            if value is not None:
                bounds[kind] = value

    # The common closed range reads better as a single phrase than as two clauses.
    if "ge" in bounds and "le" in bounds:
        return f"between {bounds['ge']} and {bounds['le']} (inclusive)"
    if "gt" in bounds and "lt" in bounds:
        return f"between {bounds['gt']} and {bounds['lt']} (exclusive)"

    phrases = []
    if "ge" in bounds:
        phrases.append(f"{bounds['ge']} or greater")
    if "gt" in bounds:
        phrases.append(f"greater than {bounds['gt']}")
    if "le" in bounds:
        phrases.append(f"{bounds['le']} or less")
    if "lt" in bounds:
        phrases.append(f"less than {bounds['lt']}")
    return " and ".join(phrases)


def _number_to_string(label: str, metadata: Any) -> str:
    """
    Append any numeric bounds to a number's label, e.g. "Integer number between 0 and 3
    (inclusive)". Bounds matter to the model: they are the only place an allowed range is
    stated once a field stops being an enum.
    """
    bounds = _bounds_to_string(metadata)
    return f"{label} {bounds}" if bounds else label


def _type_to_string(type_hint: Any, metadata: Any = ()) -> str:
    """
    Render a type hint: a field's annotation, or a list's element type when recursing.
    `metadata` is the field's FieldInfo.metadata, which carries the ge/le/gt/lt bounds that
    the annotation alone does not express.
    """
    base, is_optional = _unwrap_optional(type_hint)
    if get_origin(base) is list:
        args = get_args(base)
        # Bounds belong to the field, not the element type, so they are deliberately not
        # passed down to the inner rendering.
        inner = _type_to_string(args[0]) if args else "Any"
        rendered = f"A list of [{inner}]"
    elif _extract_enum_type(base):
        rendered = f"{base.__name__} (Choice Value)"
    elif base is bool:
        rendered = "True or False"
    elif base is str:
        rendered = "Plaintext string"
    elif base is int:
        rendered = _number_to_string("Integer number", metadata)
    elif base is float:
        rendered = _number_to_string("Decimal number", metadata)
    elif isinstance(base, type):
        rendered = base.__name__
    else:
        # Clean up the typing module's prefixes, e.g. "typing.Any" -> "Any"
        rendered = str(base).replace("typing.", "")
    if is_optional:
        return f"Optional mention of [{rendered}]"
    return rendered


def _render_model_fields(current_cls: ModelType, indent_level: int, indent: str) -> list[str]:
    """
    Walk a model class and render its fields, recursing into nested models, as a list of lines.
    """
    lines = []
    span_augmented = pydantic_primitives.is_span_augmented(current_cls)
    current_indent = indent * indent_level

    for name, field in current_cls.model_fields.items():
        if span_augmented and name in _SPAN_FIELDS:
            continue

        annotation = field.annotation
        nested_model, is_list = _extract_model_type(annotation)
        if nested_model:
            if is_list:
                lines.append(
                    f"{current_indent}{name}: A (possibly empty) list of "
                    f"{nested_model.__name__} instances, which contain:"
                )
            else:
                lines.append(f"{current_indent}{name}:")
            lines += _render_model_fields(nested_model, indent_level + 1, indent)
            lines += ["", ""]
            continue

        # A leaf field. Its bounds live on the FieldInfo, not the annotation.
        lines.append(f"{current_indent}{name} = {_type_to_string(annotation, field.metadata)}")

        # Then its description and enum choices, as comments one level further in
        comments = []
        if field.description:
            comments.append(field.description)
        enum_type = _extract_enum_type(annotation)
        if enum_type:
            comments.append("Possible Values:")
            comments += [f"  - {value.value}" for value in enum_type]
        lines += [f"{current_indent}{indent}# {comment}" for comment in comments]

    return lines

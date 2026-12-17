"""
Makes a study's JSON schema acceptable to Claude's structured outputs.

Structured outputs (Bedrock Converse's `outputConfig.textFormat`, or strict tools) constrain the
model to a JSON schema, but only to a subset of JSON Schema: no numeric or length limits, every
object closed with `additionalProperties: false`, a short list of string formats, and so on.

This mirrors what Anthropic's SDKs do (their `transform_schema()`), without the dependency:
https://platform.claude.com/docs/en/build-with-claude/structured-outputs#how-sdk-transformation-works

- unsupported constraints are removed, and noted in the field's description instead, so the
  model still reads them as guidance
- every object gets `additionalProperties: false`
- unsupported string formats are dropped the same way

On top of that, a small integer range (like a 0-3 score) becomes an `enum`, which structured
outputs *can* enforce, rather than a hint.

Nothing is lost by dropping a constraint: every answer is still validated against the study's
own Pydantic model, which has the full, original schema.
"""

import copy
import json
import re

from pydantic import BaseModel

# Constraint keywords that structured outputs reject
_UNSUPPORTED_KEYWORDS = (
    "minimum",
    "maximum",
    "exclusiveMinimum",
    "exclusiveMaximum",
    "multipleOf",
    "minLength",
    "maxLength",
    "maxItems",
    "uniqueItems",
    "minProperties",
    "maxProperties",
    "contains",
    "minContains",
    "maxContains",
)

# The following are known to be supported in structured outputs
_SUPPORTED_FORMATS = frozenset(
    {"date-time", "time", "date", "duration", "email", "hostname", "uri", "ipv4", "ipv6", "uuid"}
)

# Regex features structured outputs can't compile: lookaround, backreferences, word boundaries.
# (The lookbehind skips an escaped backslash, like the "\\b" in "C:\\bin".)
_UNSUPPORTED_PATTERN = re.compile(r"\(\?<?[=!]|(?<!\\)\\[bB1-9]")

# Integer ranges with at most this many values become an enum.
# Enforcing a range as a list of values is cheap, but a long list just bloats the schema.
MAX_ENUM_RANGE = 20

# Keywords whose value is a schema, a list of schemas, or a mapping of names to schemas.
# Only these are walked, so that a property *named* "minimum" (or a default value holding one)
# is left alone.
_SUBSCHEMA_KEYWORDS = ("items", "additionalProperties", "not")
_SUBSCHEMA_LIST_KEYWORDS = ("anyOf", "allOf", "oneOf", "prefixItems")
_SUBSCHEMA_MAP_KEYWORDS = ("properties", "$defs", "definitions", "patternProperties")

# Size limits, as measured against Bedrock (Claude Opus 5.5, December 2026).
# The first two are checked up front, and match Anthropic's documented limits.
# A shared $def counts once.
MAX_OPTIONAL_PROPERTIES = 24
MAX_UNION_PROPERTIES = 16
# This third limit isn't named, but experimentally more optional properties than this in one object
# fail grammar compilation ("Schema is too complex"), after a wait of up to 90 seconds.
MAX_OPTIONAL_PROPERTIES_PER_OBJECT = 12


def transform_schema(schema: type[BaseModel] | dict) -> dict:
    """
    Returns a copy of the schema that Claude's structured outputs will accept.
    """
    if isinstance(schema, type) and issubclass(schema, BaseModel):
        schema = schema.model_json_schema()
    schema = copy.deepcopy(schema)
    _transform_node(schema)
    return schema


def check_limits(schema: dict) -> str | None:
    """
    Says the first reason seen why structured outputs would reject this (transformed) schema,
    returns that reason or None if it fits.
    """
    optional = unions = 0
    busiest_object = 0
    for node in _subschemas(schema):
        properties = node.get("properties", {})
        required = set(node.get("required", []))
        object_optional = sum(1 for name in properties if name not in required)
        optional += object_optional
        busiest_object = max(busiest_object, object_optional)
        unions += sum(
            1
            for prop in properties.values()
            if "anyOf" in prop or isinstance(prop.get("type"), list)
        )

    if optional > MAX_OPTIONAL_PROPERTIES:
        return f"{optional} optional properties, over the limit of {MAX_OPTIONAL_PROPERTIES}"
    if unions > MAX_UNION_PROPERTIES:
        return f"{unions} properties with union types, over the limit of {MAX_UNION_PROPERTIES}"
    if busiest_object > MAX_OPTIONAL_PROPERTIES_PER_OBJECT:
        return (
            f"an object with {busiest_object} optional properties, "
            f"over the limit of {MAX_OPTIONAL_PROPERTIES_PER_OBJECT}"
        )
    return None


def _subschemas(node: dict):
    """
    Yields the node and every schema nested in it (each $def once, not once per use).
    """
    yield node
    for key in _SUBSCHEMA_KEYWORDS:
        if isinstance(node.get(key), dict):
            yield from _subschemas(node[key])
    for key in _SUBSCHEMA_LIST_KEYWORDS:
        for subschema in node.get(key, []):
            yield from _subschemas(subschema)
    for key in _SUBSCHEMA_MAP_KEYWORDS:
        for subschema in node.get(key, {}).values():
            yield from _subschemas(subschema)


def _transform_node(node: dict) -> None:
    # Always transform the range to an enum first, so that a small integer range doesn't get removed
    # as an unsupported constraint, and then the enum is left alone.
    _try_range_to_enum(node)

    removed = {key: node.pop(key) for key in _UNSUPPORTED_KEYWORDS if key in node}
    if node.get("minItems", 0) > 1:  # only 0 or 1 are supported
        removed["minItems"] = node.pop("minItems")
    if "format" in node and node["format"] not in _SUPPORTED_FORMATS:
        removed["format"] = node.pop("format")
    if "pattern" in node and _UNSUPPORTED_PATTERN.search(node["pattern"]):
        removed["pattern"] = node.pop("pattern")
    if "oneOf" in node:  # not supported, and anyOf is the closest match
        node["anyOf"] = node.pop("oneOf")
        node.pop("discriminator", None)  # Pydantic's OpenAPI hint for oneOf, meaningless here

    if removed:
        hint = ", ".join(f"{key}: {json.dumps(value)}" for key, value in removed.items())
        description = node.get("description")
        node["description"] = f"{description}\n\n{{{hint}}}" if description else f"{{{hint}}}"

    if node.get("type") == "object" or "properties" in node:
        # This also closes free-form dict fields, so the model can only answer {} for them.
        # That matches the SDKs, and is fine for us: our studies list every field.
        node["additionalProperties"] = False

    for key in _SUBSCHEMA_KEYWORDS:
        if isinstance(node.get(key), dict):
            _transform_node(node[key])
    for key in _SUBSCHEMA_LIST_KEYWORDS:
        for subschema in node.get(key, []):
            _transform_node(subschema)
    for key in _SUBSCHEMA_MAP_KEYWORDS:
        for subschema in node.get(key, {}).values():
            _transform_node(subschema)


def _try_range_to_enum(node: dict) -> None:
    """
    Early Return if the node is not an integer with a minimum and maximum,
    or if it already has an enum.
    Otherwise, turns a small, bounded integer range into the list of its values.
    """
    if node.get("type") != "integer" or "enum" in node:
        return
    low, high = node.get("minimum"), node.get("maximum")
    if not isinstance(low, int) or not isinstance(high, int):
        return
    if "exclusiveMinimum" in node or "exclusiveMaximum" in node or "multipleOf" in node:
        return  # rare enough that it's not worth the arithmetic, so just leave it as a hint
    if not 0 < high - low + 1 <= MAX_ENUM_RANGE:
        return
    node["enum"] = list(range(low, high + 1))
    del node["minimum"], node["maximum"]

"""Tests for the generic clinical event atoms"""

import jambo
import pydantic
import pytest

from cumulus_library.builders.nlp import clinical_events, driver, pydantic_primitives
from cumulus_library.builders.nlp.providers import claude_schema

EVENTS = [
    clinical_events.ConditionEvent,
    clinical_events.SymptomEvent,
    clinical_events.MedicationEvent,
    clinical_events.ProcedureEvent,
    clinical_events.MeasurementEvent,
]


@pytest.mark.parametrize("event", EVENTS)
def test_every_attribute_has_its_own_spans(event):
    for name, field in event.model_fields.items():
        assert issubclass(field.annotation, pydantic_primitives.SpanAugmentedMention), name


@pytest.mark.parametrize("event", EVENTS)
def test_note_text_only_goes_in_spans(event):
    """Free text fields would put note text (and maybe PHI) in the database, so keep a list"""
    allowed = {"drug_name", "event_date", "unit"}
    free_text = {
        name
        for mention in event.model_fields.values()
        for name, field in mention.annotation.model_fields.items()
        if field.annotation in (str, str | None)
    }
    assert free_text <= allowed


@pytest.mark.parametrize("event", EVENTS)
def test_schema_works_with_pipeline(event):
    """The schema can be rebuilt by jambo, stored in parquet, and enforced by Claude"""
    annotation = pydantic.create_model("Annotation", events=(list[event], ...))
    schema = annotation.model_json_schema()

    rebuilt = jambo.SchemaConverter.build(schema)
    assert driver.convert_pydantic_fields_to_pyarrow(rebuilt.model_fields)
    assert claude_schema.check_limits(claude_schema.transform_schema(schema)) is None


@pytest.mark.parametrize("value", ["2021", "2021-03", "2021-03-15", None])
def test_partial_dates(value):
    mention = clinical_events.EventDateMention(has_mention=True, spans=[], event_date=value)
    assert mention.event_date == value


@pytest.mark.parametrize("value", ["March 2021", "2021-3", "2021-03-15T00:00", ""])
def test_bad_partial_dates(value):
    with pytest.raises(pydantic.ValidationError):
        clinical_events.EventDateMention(has_mention=True, spans=[], event_date=value)

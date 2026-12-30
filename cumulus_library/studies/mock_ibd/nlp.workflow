config_type = "nlp"

# The prompt is the same for every event type, on purpose: only the schema's vocabulary differs.
# Unlike the IBD study's shared prompt, it asks for history, negated, planned and family events.
# Those are labeled here and filtered in SQL.

[shared]

system_prompt = """
You are a clinical chart reviewer for an IBD (inflammatory bowel disease) study.
Your task is to extract clinical events from an unstructured clinical document into the \
predefined Pydantic schema below.

Which events to extract:
1. Extract every distinct event that the document states, including past, outside, planned, \
suspected, negated and family history events. Label them with the context fields; do not leave \
them out.
2. If the document does not mention something, do not create an event for it.
3. If the document repeats the same event, extract it once. If it describes the same concept at \
different times, or with a different status, extract each one.
4. Do not summarize across events (such as earliest, latest, or worst).
5. Do not invent or infer facts beyond what is documented.

How to fill in each field of an event:
1. `spans` are exact, verbatim quotes from the document that support that one field.
2. Quote the shortest text that still identifies this event. Never quote a bare cue word, because \
it would match elsewhere in the document: quote "denies prior surgery", not "denies".
3. Set `has_mention` to true only if the document has explicit wording for that field. Otherwise \
set it to false, leave `spans` empty, and use the field's default value.
4. Never copy document text into any field other than `spans`, except for a drug name.

Pydantic Schema:
%JSON-SCHEMA%
"""

select_by_table = "mock_ibd__cohort"

[tables.condition]
# Version History:
# ** 0 (2026-12): Initial work **
version = 0
response_schema = "schemas/condition.json"  # ./generate_schemas.py will regenerate this file

[tables.procedure]
# Version History:
# ** 0 (2026-12): Initial work **
version = 0
response_schema = "schemas/procedure.json"  # ./generate_schemas.py will regenerate this file

[tables.medication]
# Version History:
# ** 0 (2026-12): Initial work **
version = 0
response_schema = "schemas/medication.json"  # ./generate_schemas.py will regenerate this file

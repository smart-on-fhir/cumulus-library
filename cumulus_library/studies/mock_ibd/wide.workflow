config_type = "nlp_wide"

# One row per event. The first ten columns are the same for every event type.
#
# - is_patient_fact: the filter that the IBD study's models ask the LLM to apply (no negated,
#   suspected, planned or family events)
# - event_date_iso and event_date_precision: the IBD study's way of writing dates, derived from
#   the partial date

[tables.condition]
unnest_paths = [{ path = "events", alias = "event" }]
columns = [
    "concept.concept",
    "assertion.assertion",
    "experiencer.experiencer",
    "time_relation.time_relation",
    "care_setting.care_setting",
    "event_date.event_date",
    { alias = "event_date_iso", expr = "CASE LENGTH(event.event_date.event_date) WHEN 4 THEN CONCAT(event.event_date.event_date, '-01-01') WHEN 7 THEN CONCAT(event.event_date.event_date, '-01') ELSE event.event_date.event_date END" },
    { alias = "event_date_precision", expr = "CASE LENGTH(event.event_date.event_date) WHEN 4 THEN 'YEAR' WHEN 7 THEN 'MONTH' WHEN 10 THEN 'DAY' END" },
    { alias = "has_date_text", path = "event_date.has_mention", sql_type = "boolean" },
    { alias = "is_patient_fact", expr = "event.assertion.assertion = 'AFFIRMED' AND event.experiencer.experiencer = 'PATIENT'", sql_type = "boolean" },
    "clinical_status.clinical_status",
    "severity.severity",
    "diagnostic_basis.diagnostic_basis",
]

[tables.procedure]
unnest_paths = [{ path = "events", alias = "event" }]
columns = [
    "concept.concept",
    "assertion.assertion",
    "experiencer.experiencer",
    "time_relation.time_relation",
    "care_setting.care_setting",
    "event_date.event_date",
    { alias = "event_date_iso", expr = "CASE LENGTH(event.event_date.event_date) WHEN 4 THEN CONCAT(event.event_date.event_date, '-01-01') WHEN 7 THEN CONCAT(event.event_date.event_date, '-01') ELSE event.event_date.event_date END" },
    { alias = "event_date_precision", expr = "CASE LENGTH(event.event_date.event_date) WHEN 4 THEN 'YEAR' WHEN 7 THEN 'MONTH' WHEN 10 THEN 'DAY' END" },
    { alias = "has_date_text", path = "event_date.has_mention", sql_type = "boolean" },
    { alias = "is_patient_fact", expr = "event.assertion.assertion = 'AFFIRMED' AND event.experiencer.experiencer = 'PATIENT'", sql_type = "boolean" },
    { alias = "has_finding", path = "finding.has_mention", sql_type = "boolean" },
]

[tables.medication]
unnest_paths = [{ path = "events", alias = "event" }]
columns = [
    "concept.concept",
    "assertion.assertion",
    "experiencer.experiencer",
    "time_relation.time_relation",
    "care_setting.care_setting",
    "event_date.event_date",
    { alias = "event_date_iso", expr = "CASE LENGTH(event.event_date.event_date) WHEN 4 THEN CONCAT(event.event_date.event_date, '-01-01') WHEN 7 THEN CONCAT(event.event_date.event_date, '-01') ELSE event.event_date.event_date END" },
    { alias = "event_date_precision", expr = "CASE LENGTH(event.event_date.event_date) WHEN 4 THEN 'YEAR' WHEN 7 THEN 'MONTH' WHEN 10 THEN 'DAY' END" },
    { alias = "has_date_text", path = "event_date.has_mention", sql_type = "boolean" },
    { alias = "is_patient_fact", expr = "event.assertion.assertion = 'AFFIRMED' AND event.experiencer.experiencer = 'PATIENT'", sql_type = "boolean" },
    "concept.drug_name",
    "medication_action.medication_action",
    "change_reason.change_reason",
    "adverse_event.adverse_event",
    { alias = "has_dose", path = "dose.has_mention", sql_type = "boolean" },
]

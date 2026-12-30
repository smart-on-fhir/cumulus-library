config_type = "nlp_highlight"

# Each attribute gets highlights of its own, rather than one merged region per event as in the IBD
# study. The NLP driver records every place a quote appears in the note, so a merged region can
# stretch from the first use of "Crohn's disease" to the last one.
#
# `require` is left off where the default is meaningful. An attribute with no wording of its own
# has no spans, so it has no rows either way.

[[tables.condition.mentions]]
ls_variable_name = "Condition"
ls_subvalue_name = "Concept"
path = "concept.concept"
span_path = "concept.spans"
within = ["events"]
require = "nota"

[[tables.condition.mentions]]
ls_variable_name = "Condition Context"
ls_subvalue_name = "Assertion"
path = "assertion.assertion"
span_path = "assertion.spans"
within = ["events"]

[[tables.condition.mentions]]
ls_variable_name = "Condition Context"
ls_subvalue_name = "Experiencer"
path = "experiencer.experiencer"
span_path = "experiencer.spans"
within = ["events"]

[[tables.condition.mentions]]
ls_variable_name = "Condition Context"
ls_subvalue_name = "Date"
path = "event_date.event_date"
span_path = "event_date.spans"
within = ["events"]

[[tables.condition.mentions]]
ls_variable_name = "Condition Detail"
ls_subvalue_name = "Clinical Status"
path = "clinical_status.clinical_status"
span_path = "clinical_status.spans"
within = ["events"]
require = "not_mentioned"

[[tables.condition.mentions]]
ls_variable_name = "Condition Detail"
ls_subvalue_name = "Severity"
path = "severity.severity"
span_path = "severity.spans"
within = ["events"]
require = "not_mentioned"

[[tables.condition.mentions]]
ls_variable_name = "Condition Detail"
ls_subvalue_name = "Diagnostic Basis"
path = "diagnostic_basis.diagnostic_basis"
span_path = "diagnostic_basis.spans"
within = ["events"]
require = "not_mentioned"

[[tables.procedure.mentions]]
ls_variable_name = "Procedure"
ls_subvalue_name = "Concept"
path = "concept.concept"
span_path = "concept.spans"
within = ["events"]
require = "nota"

[[tables.procedure.mentions]]
ls_variable_name = "Procedure Context"
ls_subvalue_name = "Assertion"
path = "assertion.assertion"
span_path = "assertion.spans"
within = ["events"]

[[tables.procedure.mentions]]
ls_variable_name = "Procedure Context"
ls_subvalue_name = "Experiencer"
path = "experiencer.experiencer"
span_path = "experiencer.spans"
within = ["events"]

[[tables.procedure.mentions]]
ls_variable_name = "Procedure Context"
ls_subvalue_name = "Date"
path = "event_date.event_date"
span_path = "event_date.spans"
within = ["events"]

[[tables.procedure.mentions]]
ls_variable_name = "Procedure Detail"
ls_subvalue_name = "Has Finding"
path = "finding.has_mention"
span_path = "finding.spans"
within = ["events"]

[[tables.medication.mentions]]
ls_variable_name = "Medication"
ls_subvalue_name = "Concept"
path = "concept.concept"
span_path = "concept.spans"
within = ["events"]
require = "nota"

[[tables.medication.mentions]]
ls_variable_name = "Medication Context"
ls_subvalue_name = "Assertion"
path = "assertion.assertion"
span_path = "assertion.spans"
within = ["events"]

[[tables.medication.mentions]]
ls_variable_name = "Medication Context"
ls_subvalue_name = "Experiencer"
path = "experiencer.experiencer"
span_path = "experiencer.spans"
within = ["events"]

[[tables.medication.mentions]]
ls_variable_name = "Medication Context"
ls_subvalue_name = "Date"
path = "event_date.event_date"
span_path = "event_date.spans"
within = ["events"]

[[tables.medication.mentions]]
ls_variable_name = "Medication Detail"
ls_subvalue_name = "Action"
path = "medication_action.medication_action"
span_path = "medication_action.spans"
within = ["events"]

[[tables.medication.mentions]]
ls_variable_name = "Medication Detail"
ls_subvalue_name = "Change Reason"
path = "change_reason.change_reason"
span_path = "change_reason.spans"
within = ["events"]
require = "not_mentioned"

[[tables.medication.mentions]]
ls_variable_name = "Medication Detail"
ls_subvalue_name = "Adverse Event"
path = "adverse_event.adverse_event"
span_path = "adverse_event.spans"
within = ["events"]
require = "nota"

[[tables.medication.mentions]]
ls_variable_name = "Medication Detail"
ls_subvalue_name = "Has Dose"
path = "dose.has_mention"
span_path = "dose.spans"
within = ["events"]

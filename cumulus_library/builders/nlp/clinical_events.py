"""Reusable clinical event atoms for NLP response schemas

Five event types (condition, symptom, medication, procedure, measurement) share one set of context
attributes. A study subclasses an event, narrows its `concept` to a vocabulary, and reuses the rest:

    class IbdConditionConcept(ConceptMention):
        concept: IbdCondition = pydantic.Field(..., description="CD: Crohn's disease; ...")

    class IbdConditionEvent(ConditionEvent):
        concept: IbdConditionConcept

Design rules:

- An event is a container, and every attribute in it is its own SpanAugmentedMention. "Denies
  surgery" backs the assertion, "March 2021" backs the date, and each can be checked alone.
- An attribute's `has_mention` says whether the note has explicit wording for it. If it's false,
  `spans` is empty and the value is a default (e.g. an ordinary statement is AFFIRMED with no cue).
- "Not documented" means the event isn't emitted. A documented negative is emitted, as NEGATED.
- The LLM reads, SQL decides. Negated, possible, planned and family events are all emitted and
  labeled, then filtered downstream, so that changing a study rule doesn't need an NLP rerun.
- No aggregation in the LLM ("earliest", "most recent"). Each one is its own event.
- Note text only ever goes in `spans`, which the NLP driver turns into character offsets. Any other
  string field reaches the database as written, and could carry PHI. That's why details such as a
  dose are bare spans here, rather than `dose_text` strings.
- Dates are FHIR partial dates ("2021", "2021-03", "2021-03-15"), so precision is the string length.

Docstrings and field descriptions are sent to the LLM with every note, so they only hold extraction
rules. Rationale belongs in comments. Rules that apply to all attributes (like how to quote spans)
belong in the study's prompt: see studies/mock_ibd/nlp.workflow for wording to copy.
"""

import enum

import pydantic

from cumulus_library.builders.nlp.pydantic_primitives import SpanAugmentedMention

PARTIAL_DATE_PATTERN = r"^\d{4}(-\d{2}(-\d{2})?)?$"


###############################################################################
# Context attributes, shared by every event
# (from i2b2 assertion, ConText experiencer, and THYME DocTimeRel)
###############################################################################
class ConceptMention(SpanAugmentedMention):
    """What the event is about. Spans quote the concept as written."""

    # Studies subclass this to add a `concept` enum. has_mention is always true in practice, even
    # for a negated event: the concept was mentioned, and `assertion` says that it was denied.


class Assertion(enum.StrEnum):
    AFFIRMED = "AFFIRMED"
    NEGATED = "NEGATED"
    POSSIBLE = "POSSIBLE"
    HYPOTHETICAL = "HYPOTHETICAL"


class AssertionMention(SpanAugmentedMention):
    assertion: Assertion = pydantic.Field(
        ...,
        description=(
            "AFFIRMED: happened, is present, was given or done (use for plain statements); "
            "NEGATED: denied, ruled out, never taken, not done; "
            "POSSIBLE: suspected, probable, rule-out pending, 'concern for'; "
            "HYPOTHETICAL: planned, recommended, considered, or conditional ('if flares, start X')."
        ),
    )


class Experiencer(enum.StrEnum):
    PATIENT = "PATIENT"
    FAMILY = "FAMILY"
    OTHER = "OTHER"


class ExperiencerMention(SpanAugmentedMention):
    experiencer: Experiencer = pydantic.Field(
        Experiencer.PATIENT, description="Who the event is about. PATIENT unless stated otherwise."
    )


class TimeRelation(enum.StrEnum):
    BEFORE = "BEFORE"
    OVERLAP = "OVERLAP"
    AFTER = "AFTER"
    NOT_MENTIONED = "NOT_MENTIONED"


class TimeRelationMention(SpanAugmentedMention):
    time_relation: TimeRelation = pydantic.Field(
        TimeRelation.NOT_MENTIONED,
        description=(
            "When the event happens relative to this note. "
            "BEFORE: history, prior course, past procedure; "
            "OVERLAP: current, ongoing, or at this visit; "
            "AFTER: scheduled or planned; "
            "NOT_MENTIONED: unclear."
        ),
    )


class EventDateMention(SpanAugmentedMention):
    """Spans quote the date or time expression, including relative ones ('2 weeks ago')."""

    event_date: str | None = pydantic.Field(
        None,
        pattern=PARTIAL_DATE_PATTERN,
        description=(
            "Date as precisely as stated: YYYY, YYYY-MM or YYYY-MM-DD. Null when the note gives "
            "no calendar date. Do not calculate dates from relative expressions or ages."
        ),
    )


class CareSetting(enum.StrEnum):
    HERE = "HERE"
    ELSEWHERE = "ELSEWHERE"
    NOT_MENTIONED = "NOT_MENTIONED"


# The coded record only covers care given here, so this is what lets SQL tell a transfer patient's
# outside diagnosis or prior therapy from a new one.
class CareSettingMention(SpanAugmentedMention):
    care_setting: CareSetting = pydantic.Field(
        CareSetting.NOT_MENTIONED,
        description=(
            "Where the care happened. "
            "HERE: the institution that wrote this note; "
            "ELSEWHERE: outside hospital, prior provider, another country; "
            "NOT_MENTIONED: not stated."
        ),
    )


class ClinicalEvent(pydantic.BaseModel):
    """One mention of one clinical concept, with its context."""

    concept: ConceptMention
    assertion: AssertionMention
    experiencer: ExperiencerMention
    time_relation: TimeRelationMention
    event_date: EventDateMention
    care_setting: CareSettingMention


###############################################################################
# Conditions and symptoms
###############################################################################
class ClinicalStatus(enum.StrEnum):  # a subset of FHIR Condition.clinicalStatus
    ACTIVE = "ACTIVE"
    REMISSION = "REMISSION"
    RESOLVED = "RESOLVED"
    NOT_MENTIONED = "NOT_MENTIONED"


class ClinicalStatusMention(SpanAugmentedMention):
    clinical_status: ClinicalStatus = pydantic.Field(
        ClinicalStatus.NOT_MENTIONED,
        description=(
            "ACTIVE: active, flaring, or inflamed; "
            "REMISSION: remission, quiescent, or inactive; "
            "RESOLVED: no longer has the condition; "
            "NOT_MENTIONED: status not stated."
        ),
    )


class Severity(enum.StrEnum):
    NONE = "NONE"
    MILD = "MILD"
    MODERATE = "MODERATE"
    SEVERE = "SEVERE"
    NOT_MENTIONED = "NOT_MENTIONED"


class SeverityMention(SpanAugmentedMention):
    severity: Severity = pydantic.Field(
        Severity.NOT_MENTIONED,
        description=(
            "Severity as the clinician words it. For a range, use the upper end "
            "('moderate to severe' is SEVERE). Do not infer it from treatment. "
            "NONE: explicitly none; NOT_MENTIONED: no severity stated."
        ),
    )


class DiagnosticBasis(enum.StrEnum):  # a coarse FHIR Condition.evidence
    CLINICAL = "CLINICAL"
    IMAGING = "IMAGING"
    ENDOSCOPY = "ENDOSCOPY"
    PATHOLOGY = "PATHOLOGY"
    GENETIC = "GENETIC"
    LAB = "LAB"
    NOT_MENTIONED = "NOT_MENTIONED"


class DiagnosticBasisMention(SpanAugmentedMention):
    diagnostic_basis: DiagnosticBasis = pydantic.Field(
        DiagnosticBasis.NOT_MENTIONED,
        description="The evidence that the note says established the condition.",
    )


class ConditionEvent(ClinicalEvent):
    """A diagnosis or disease state. event_date is the diagnosis date."""

    clinical_status: ClinicalStatusMention
    severity: SeverityMention
    diagnostic_basis: DiagnosticBasisMention


class FrequencyPeriod(enum.StrEnum):
    DAY = "DAY"
    WEEK = "WEEK"
    MONTH = "MONTH"
    YEAR = "YEAR"


class FrequencyMention(SpanAugmentedMention):
    frequency: float | None = pydantic.Field(
        None,
        description="Count per period: 6 for '6 stools a day'. Use the upper bound of a range.",
    )
    frequency_period: FrequencyPeriod | None = None


class AttributionMention(SpanAugmentedMention):
    """The cause that the note gives for this symptom."""


class SymptomEvent(ClinicalEvent):
    """A sign or symptom. event_date is the onset."""

    severity: SeverityMention
    frequency: FrequencyMention
    attribution: AttributionMention


###############################################################################
# Medications
###############################################################################
class MedicationConceptMention(ConceptMention):
    """The drug. Spans quote the drug, brand, or class phrase as written."""

    # The one free text string in these atoms. The set of drug names is closed enough not to carry
    # PHI, and a class vocabulary alone can't tell which drug it was.
    drug_name: str | None = pydantic.Field(
        None,
        description="Drug name only, as written. Null when the note names only a drug class.",
    )


class MedicationAction(enum.StrEnum):  # CMED dispositions, collapsed
    START = "START"
    STOP = "STOP"
    CONTINUE = "CONTINUE"
    DOSE_CHANGE = "DOSE_CHANGE"
    HOLD = "HOLD"
    MENTION = "MENTION"


class MedicationActionMention(SpanAugmentedMention):
    medication_action: MedicationAction = pydantic.Field(
        ...,
        description=(
            "START: first dose, or a restart; "
            "STOP: ended, discontinued, or replaced by another drug; "
            "CONTINUE: ongoing with no change, including a switch to a biosimilar; "
            "DOSE_CHANGE: dose or interval changed, including a taper in progress; "
            "HOLD: paused temporarily; "
            "MENTION: named with no action, such as an entry in a medication list."
        ),
    )


class ChangeReason(enum.StrEnum):
    INEFFECTIVE = "INEFFECTIVE"
    ADVERSE_EVENT = "ADVERSE_EVENT"
    COMPLETED = "COMPLETED"
    REMISSION = "REMISSION"
    ACCESS = "ACCESS"
    PATIENT_CHOICE = "PATIENT_CHOICE"
    OTHER = "OTHER"
    NOT_MENTIONED = "NOT_MENTIONED"


class ChangeReasonMention(SpanAugmentedMention):
    change_reason: ChangeReason = pydantic.Field(
        ChangeReason.NOT_MENTIONED,
        description=(
            "The reason that the note gives for the action. "
            "INEFFECTIVE: non-response, loss of response, or 'failed'; "
            "ADVERSE_EVENT: toxicity, intolerance, reaction, or allergy; "
            "COMPLETED: planned course or taper finished; "
            "REMISSION: stopped or reduced because the disease is quiet; "
            "ACCESS: insurance, cost, or supply; "
            "PATIENT_CHOICE: preference or adherence; "
            "OTHER: any other stated reason; "
            "NOT_MENTIONED: no reason given."
        ),
    )


class AdverseEventMention(SpanAugmentedMention):
    """An adverse event that the note attributes to this drug."""


class DoseMention(SpanAugmentedMention):
    """The dose, route and frequency."""


class MedicationEvent(ClinicalEvent):
    """One action on one drug. event_date is the date of that action."""

    concept: MedicationConceptMention
    medication_action: MedicationActionMention
    change_reason: ChangeReasonMention
    adverse_event: AdverseEventMention
    dose: DoseMention


###############################################################################
# Procedures
###############################################################################
class FindingMention(SpanAugmentedMention):
    """The key result of the procedure."""


class ProcedureEvent(ClinicalEvent):
    """A procedure, surgery or test. AFFIRMED means it was done, HYPOTHETICAL that it's planned."""

    finding: FindingMention


###############################################################################
# Measurements
###############################################################################
class MeasuredValueMention(SpanAugmentedMention):
    """The result. For a result that isn't numeric, quote it in spans and leave value null."""

    value: float | None = None
    unit: str | None = pydantic.Field(None, description="Unit of measure only, as written.")


class Interpretation(enum.StrEnum):  # a subset of HL7 v3 ObservationInterpretation
    LOW = "LOW"
    NORMAL = "NORMAL"
    HIGH = "HIGH"
    ABNORMAL = "ABNORMAL"
    NOT_MENTIONED = "NOT_MENTIONED"


class InterpretationMention(SpanAugmentedMention):
    interpretation: Interpretation = pydantic.Field(
        Interpretation.NOT_MENTIONED,
        description="How the note interprets the result. Do not interpret the number yourself.",
    )


class MeasurementEvent(ClinicalEvent):
    """A lab, vital, or score, as narrated. event_date is when it was measured."""

    measured_value: MeasuredValueMention
    interpretation: InterpretationMention

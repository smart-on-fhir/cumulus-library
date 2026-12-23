# ruff: noqa: E501 -- the descriptions keep IBD's line breaks, so this diffs cleanly against it
from enum import StrEnum

from pydantic import BaseModel, Field

from cumulus_library.builders.nlp import DatePrecision, SpanAugmentedMention

ISO_DATE_PATTERN = r"^\d{4}-\d{2}-\d{2}$"


class RxStartTiming(StrEnum):
    FIRST_DOSE_THIS_ENCOUNTER = "FIRST_DOSE_THIS_ENCOUNTER"
    STARTED_BEFORE_THIS_ENCOUNTER = "STARTED_BEFORE_THIS_ENCOUNTER"
    PLANNED_AFTER_THIS_ENCOUNTER = "PLANNED_AFTER_THIS_ENCOUNTER"
    NONE_OF_THE_ABOVE = "NONE_OF_THE_ABOVE"


class RxStartDateMention(SpanAugmentedMention):
    rx_start_date: str | None = Field(
        None,
        pattern=ISO_DATE_PATTERN,
        description=(
            "Date of the first dose of this course, including a documented outside start or restart, "
            "in ISO YYYY-MM-DD format (e.g. 2021-01-15). When the text gives a date, always emit a "
            "full YYYY-MM-DD value. If only month or year precision is supported by the text, use the "
            "first possible date consistent with it (January 2021 -> 2021-01-01; 2021 -> 2021-01-01) "
            "and record the actual precision in rx_start_date_precision. When the text gives no start "
            "date, emit null, never a placeholder or free text such as 'unknown' or 'January 2021'."
        ),
    )
    rx_start_date_precision: DatePrecision | None = Field(
        None,
        description=(
            "Precision actually supported by the source text for rx_start_date. "
            "DAY: day, month, and year were explicitly stated; "
            "MONTH: month and year were explicitly stated; "
            "YEAR: only year was explicitly stated; "
            "Use null when rx_start_date is null."
        ),
    )
    rx_start_timing: RxStartTiming = Field(
        RxStartTiming.NONE_OF_THE_ABOVE,
        description=(
            "FIRST_DOSE_THIS_ENCOUNTER: first dose of this course explicitly given at this visit or "
            "admission ('infusion #1 administered', 'loading dose given today', 'started IV "
            "methylprednisolone on admission'); "
            "STARTED_BEFORE_THIS_ENCOUNTER: prior or ongoing use, including maintenance and past "
            "courses. A same-ingredient product or route change during ongoing use is continuation; "
            "PLANNED_AFTER_THIS_ENCOUNTER: decided, ordered, or authorized; no dose given yet; "
            "NONE_OF_THE_ABOVE: timing unclear. "
            "For EEN, the first dose is when formula-only feeding began; tube placement alone is not "
            "enough."
        ),
    )


class RxClass(StrEnum):
    ANTI_TNF = "ANTI_TNF"
    ANTI_INTERLEUKIN = "ANTI_INTERLEUKIN"
    ANTI_INTEGRIN = "ANTI_INTEGRIN"
    AMINOSALICYLATE = "AMINOSALICYLATE"
    CORTICOSTEROID = "CORTICOSTEROID"
    IMMUNOMODULATOR = "IMMUNOMODULATOR"
    JAK_INHIBITOR = "JAK_INHIBITOR"
    S1P_MODULATOR = "S1P_MODULATOR"
    EXCLUSIVE_ENTERAL_NUTRITION = "EXCLUSIVE_ENTERAL_NUTRITION"
    NONE_OF_THE_ABOVE = "NONE_OF_THE_ABOVE"


class RxClassMention(SpanAugmentedMention):
    """
    Pharmacologic class. Spans include the drug, brand, biosimilar, or class
    phrase as written; for EEN, the phrase that shows exclusivity.
    """

    rx_class: RxClass = Field(
        RxClass.NONE_OF_THE_ABOVE,
        description=(
            "ANTI_TNF: infliximab/Remicade and biosimilars (Inflectra, Renflexis, Avsola), "
            "subcutaneous infliximab/Zymfentra, adalimumab/Humira and biosimilars (Hyrimoz, Hadlima, "
            "Cyltezo, Yusimry, Amjevita), golimumab/Simponi, certolizumab/Cimzia; "
            "ANTI_INTERLEUKIN: ustekinumab/Stelara and biosimilars (Starjemza), risankizumab/Skyrizi, "
            "mirikizumab/Omvoh, guselkumab/Tremfya; "
            "ANTI_INTEGRIN: vedolizumab/Entyvio, natalizumab/Tysabri; "
            "AMINOSALICYLATE: mesalamine/5-ASA (Pentasa, Lialda, Apriso, Asacol, Delzicol, Rowasa, "
            "Canasa), sulfasalazine, balsalazide, olsalazine; "
            "CORTICOSTEROID: prednisone, prednisolone/Orapred, methylprednisolone/Solu-Medrol, "
            "hydrocortisone/Solu-Cortef, dexamethasone, budesonide; "
            "IMMUNOMODULATOR: azathioprine/Imuran, mercaptopurine/6-MP, thioguanine, methotrexate, "
            "tacrolimus, cyclosporine; "
            "JAK_INHIBITOR: tofacitinib/Xeljanz, upadacitinib/Rinvoq, filgotinib/Jyseleca; "
            "S1P_MODULATOR: ozanimod/Zeposia, etrasimod/Velsipity, or sphingosine-1-phosphate (S1P) modulator; "
            "EXCLUSIVE_ENTERAL_NUTRITION: complete liquid formula, oral or NG, as the SOLE nutrition to "
            "induce Crohn remission ('EEN', 'formula only'). A formula brand alone is not enough. "
            "Exclude partial feeds, CDED, supplements, feeds for growth, and preoperative nutrition; "
            "NONE_OF_THE_ABOVE: unclear, out of scope (antibiotics, iron, vaccines, fluids), or an "
            "IBD-class drug the note gives for another indication (methotrexate for arthritis, "
            "tacrolimus after transplant, steroids for asthma or stress dosing, steroid cream, "
            "inhaler, or eye drops)."
        ),
    )


class RxCourseEvent(StrEnum):
    EFFICACY_FAILURE = "EFFICACY_FAILURE"
    SAFETY_FAILURE = "SAFETY_FAILURE"
    NON_FAILURE_END = "NON_FAILURE_END"
    END_REASON_UNKNOWN = "END_REASON_UNKNOWN"
    NONE_OF_THE_ABOVE = "NONE_OF_THE_ABOVE"


class RxCourseEventMention(SpanAugmentedMention):
    rx_course_event: RxCourseEvent = Field(
        RxCourseEvent.NONE_OF_THE_ABOVE,
        description=(
            "EFFICACY_FAILURE: documented primary non-response, loss of response, or a statement that "
            "the drug failed or was ineffective, including historical reports. A dose increase, shorter "
            "interval, or switch alone is not enough; "
            "SAFETY_FAILURE: held or stopped for a drug-attributed toxicity, intolerance, reaction, or "
            "allergy; "
            "NON_FAILURE_END: ended for a documented non-failure reason: planned course or steroid taper "
            "completed, insurance, cost, supply, adherence, preference, pregnancy, planned surgery, "
            "intercurrent infection, remission-directed withdrawal, or transition of care; finishing "
            "induction of a drug continued as maintenance is not an end; "
            "END_REASON_UNKNOWN: stopped, or replaced by another drug, with no reason given (not "
            "NONE_OF_THE_ABOVE); "
            "NONE_OF_THE_ABOVE: no documented failure or end. A planned switch or an add-on does not "
            "end a course. "
            "A taper in progress, a dose reduction, a planned temporary hold, and a same-ingredient "
            "product change (biosimilar) do not end a course. "
            "EEN ends when exclusive feeding ends: completion or early stop for adherence is "
            "NON_FAILURE_END; stop for an attributed medical adverse event is SAFETY_FAILURE; "
            "escalation for persistent or worsening activity on EEN is EFFICACY_FAILURE. A feeding-route "
            "change or a relapse after completion is not an event of that course."
        ),
    )
    rx_course_ended_bool: bool = Field(
        False,
        description=(
            "True for a documented end, dated or not; always true for NON_FAILURE_END and "
            "END_REASON_UNKNOWN. False for ongoing therapy, a hold, or no documented end."
        ),
    )
    rx_stop_date: str | None = Field(
        None,
        pattern=ISO_DATE_PATTERN,
        description=(
            "Date this course ended, in ISO YYYY-MM-DD format (e.g. 2021-06-30); for EEN, the date "
            "exclusive feeding ended. When the text gives a date, always emit a full YYYY-MM-DD value. "
            "If only month or year precision is supported by the text, use the first possible date "
            "consistent with it (June 2021 -> 2021-06-01; 2021 -> 2021-01-01) and record the actual "
            "precision in rx_stop_date_precision. When the text gives no stop date, emit null, never a "
            "placeholder or free text. Never infer a stop from a missing refill, omission from a "
            "medication list, or expected supply."
        ),
    )
    rx_stop_date_precision: DatePrecision | None = Field(
        None,
        description=(
            "Precision actually supported by the source text for rx_stop_date. "
            "DAY: day, month, and year were explicitly stated; "
            "MONTH: month and year were explicitly stated; "
            "YEAR: only year was explicitly stated; "
            "Use null when rx_stop_date is null."
        ),
    )


class RxAdverseDrugEvent(StrEnum):
    INFECTION = "INFECTION"
    INFUSION_OR_INJECTION_REACTION = "INFUSION_OR_INJECTION_REACTION"
    MALIGNANCY = "MALIGNANCY"
    HEPATIC_OR_PANCREATIC = "HEPATIC_OR_PANCREATIC"
    CYTOPENIA = "CYTOPENIA"
    CORTICOSTEROID_TOXICITY = "CORTICOSTEROID_TOXICITY"
    CARDIOVASCULAR_OR_THROMBOTIC = "CARDIOVASCULAR_OR_THROMBOTIC"
    OTHER_TREATMENT_LIMITING = "OTHER_TREATMENT_LIMITING"
    NONE_OF_THE_ABOVE = "NONE_OF_THE_ABOVE"


class RxAdverseDrugEventMention(SpanAugmentedMention):
    """
    A treatment-limiting event the note attributes to this drug. IBD symptoms
    are not ADEs unless the note calls them drug-related.
    """

    ade: RxAdverseDrugEvent = Field(
        RxAdverseDrugEvent.NONE_OF_THE_ABOVE,
        description=(
            "INFECTION: serious or opportunistic infection, TB, zoster, sepsis, abscess, pneumonia, PML; "
            "INFUSION_OR_INJECTION_REACTION: infusion or injection-site reaction, hypersensitivity, "
            "anaphylaxis, serum sickness; "
            "MALIGNANCY: any cancer, including lymphoma, hepatosplenic T-cell lymphoma, skin cancer; "
            "HEPATIC_OR_PANCREATIC: elevated liver enzymes, hepatitis, liver injury, pancreatitis; "
            "CYTOPENIA: leukopenia, neutropenia, anemia, thrombocytopenia, marrow suppression; "
            "CORTICOSTEROID_TOXICITY: Cushingoid features, growth suppression, low bone density, "
            "striae, steroid acne, sleep, metabolic, ocular, or mood effects; "
            "CARDIOVASCULAR_OR_THROMBOTIC: MACE, VTE, DVT, PE, arterial thrombosis; "
            "OTHER_TREATMENT_LIMITING: any other drug-attributed event that led to a hold, stop, or "
            "switch, e.g. severe rash, paradoxical psoriasis, demyelination, neuropathy, seizure, renal "
            "injury; "
            "NONE_OF_THE_ABOVE: no drug-attributed event, or not treatment-limiting."
        ),
    )


class RxAnnotation(BaseModel):
    rx_name: str | None = Field(
        None,
        description=(
            "Drug name for this course, as written in the note. "
            "Null when the note names only a drug class (anti-TNF, 5-ASA, steroids, etc)."
        ),
    )
    rx_class: RxClassMention
    rx_start_date: RxStartDateMention
    rx_course_event: RxCourseEventMention
    rx_adverse_drug_events: list[RxAdverseDrugEventMention] = Field(
        default_factory=list,
        description="One mention per ADE category; empty if none.",
    )


class IbdTreatmentAnnotations(BaseModel):
    """
    One annotation per IBD course, including current, prior, outside, planned,
    and EEN. Split stop/restart courses. Tie fields and spans to the same
    course. Exclude family history.

    Dates are documented clinical event dates in YYYY-MM-DD format, or null.
    Never use the note, encounter, or refill date. Start date is null for plans
    and for an undated first dose.
    """

    rx_annotations: list[RxAnnotation] = Field(default_factory=list)

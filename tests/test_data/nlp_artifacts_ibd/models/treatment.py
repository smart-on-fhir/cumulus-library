from enum import StrEnum

from pydantic import BaseModel, Field

from cumulus_library.builders.nlp import DatePrecision, SpanAugmentedMention


###############################################################################
# How to read this file:
#
# IbdTreatmentAnnotations
# └── rx_annotations: list[RxAnnotation]
#     ├── rx_start_date: RxStartDateMention
#     ├── rx_class: RxClassMention
#     ├── rx_status: RxStatusMention
#     ├── rx_treatment_phase: RxTreatmentPhaseMention
#     ├── rx_response: RxResponseMention
#     └── rx_adverse_drug_events: list[RxAdverseDrugEventMention]
#
###############################################################################
# RxStartDate
###############################################################################
class RxStartDateMention(SpanAugmentedMention):
    rx_start_date: str | None = Field(
        None,
        description=(
            "Date of the first dose of this medication, "
            "in ISO YYYY-MM-DD format (e.g. 2021-01-15). "
            "Always emit a full YYYY-MM-DD value. "
            "If only month or year precision is supported by the text, "
            "use the first possible date consistent with it (January 2021 -> 2021-01-01; "
            "2021 -> 2021-01-01) and record the actual precision in rx_start_date_precision."
        ),
    )

    rx_start_date_precision: DatePrecision | None = Field(
        None,
        description=(
            "Precision actually supported by the source text for rx_start_date. "
            "DAY: day, month, and year were explicitly stated; "
            "MONTH: month and year were explicitly stated; "
            "YEAR: only year was explicitly stated; "
            "Use Null when rx_start_date is null."
        ),
    )


###############################################################################
# RxStatus
###############################################################################
class RxStatus(StrEnum):
    """
    Medication Status, including intent, because chart review is not always
    identical to FHIR MedicationRequest.status or MedicationRequest.intent.
    """

    INTENDED = "INTENDED"
    CANCELLED = "CANCELLED"
    ACTIVE = "ACTIVE"
    ON_HOLD = "ON_HOLD"
    COMPLETED = "COMPLETED"
    STOPPED = "STOPPED"
    NONE_OF_THE_ABOVE = "NONE_OF_THE_ABOVE"


class RxStatusMention(SpanAugmentedMention):
    rx_status: RxStatus = Field(
        RxStatus.NONE_OF_THE_ABOVE,
        description=(
            "Status of this IBD medication. Choose one: "
            "INTENDED: planned, ordered, or prescribed but not yet started; "
            "CANCELLED: order withdrawn before any doses were administered; "
            "ACTIVE: currently prescribed, currently taking, or ongoing; "
            "ON_HOLD: temporarily paused, suspended, or interrupted; "
            "COMPLETED: finite course finished as intended; "
            "STOPPED: permanently discontinued; "
            "NONE_OF_THE_ABOVE: status not mentioned, unclear, or not captured by these options."
        ),
    )


###############################################################################
# RxTreatmentPhase
###############################################################################
class RxTreatmentPhase(StrEnum):
    """
    IBD treatment phase (induction, maintenance, or rescue).
    """

    INDUCTION = "INDUCTION"
    MAINTENANCE = "MAINTENANCE"
    RESCUE = "RESCUE"
    NONE_OF_THE_ABOVE = "NONE_OF_THE_ABOVE"


class RxTreatmentPhaseMention(SpanAugmentedMention):
    rx_treatment_phase: RxTreatmentPhase = Field(
        RxTreatmentPhase.NONE_OF_THE_ABOVE,
        description=(
            "IBD treatment phase for this medication. Choose one: "
            "INDUCTION: initial therapy intended to bring active disease into remission; "
            "MAINTENANCE: ongoing therapy to sustain remission and prevent relapse; "
            "RESCUE: therapy for a severe or treatment-refractory flare; "
            "NONE_OF_THE_ABOVE: treatment phase not mentioned, unclear, "
            "or not captured by these options."
        ),
    )


###############################################################################
# RxClass
###############################################################################
class RxClass(StrEnum):
    """
    IBD Medication Class.
    """

    ANTI_TNF = "ANTI_TNF"
    ANTI_INTERLEUKIN = "ANTI_INTERLEUKIN"
    ANTI_INTEGRIN = "ANTI_INTEGRIN"
    AMINOSALICYLATE = "AMINOSALICYLATE"
    CORTICOSTEROID = "CORTICOSTEROID"
    IMMUNOMODULATOR = "IMMUNOMODULATOR"
    JAK_INHIBITOR = "JAK_INHIBITOR"
    NONE_OF_THE_ABOVE = "NONE_OF_THE_ABOVE"


class RxClassMention(SpanAugmentedMention):
    """
    A mention of an IBD medication class in the clinical record.

    Assign by pharmacologic class only. The supporting span should include the
    exact medication name, brand name, biosimilar name, abbreviation, or class
    phrase when present.

    Treatment phase, treatment intent, active-vs-historical status, and
    medication response are captured separately.
    """

    rx_class: RxClass = Field(
        RxClass.NONE_OF_THE_ABOVE,
        description=(
            "IBD medication class for this medication. Choose one: "
            "ANTI_TNF: for infliximab/Remicade and biosimilars, adalimumab/Humira and "
            "biosimilars, golimumab/Simponi, or certolizumab/Cimzia; "
            "ANTI_INTERLEUKIN: for ustekinumab/Stelara and biosimilars such as Starjemza, "
            "or risankizumab/Skyrizi; "
            "ANTI_INTEGRIN: for vedolizumab/Entyvio or natalizumab/Tysabri; "
            "AMINOSALICYLATE: for mesalamine/5-ASA names such as Pentasa, Lialda, "
            "Apriso, Asacol, Delzicol, Rowasa, Canasa, sulfasalazine, balsalazide, or olsalazine; "
            "CORTICOSTEROID: for prednisone, methylprednisolone/Solu-Medrol, "
            "hydrocortisone/Solu-Cortef, or budesonide when used as IBD therapy; "
            "IMMUNOMODULATOR: for azathioprine/Imuran, mercaptopurine/6-MP/Purinethol, "
            "methotrexate, tacrolimus, or cyclosporine; "
            "JAK_INHIBITOR: for tofacitinib/Xeljanz, upadacitinib/Rinvoq, or filgotinib/Jyseleca; "
            "NONE_OF_THE_ABOVE: if no IBD medication class can be inferred, the class is unclear, "
            "or the medication is outside these classes, "
            "such as antibiotics, antiemetics, iron, vaccines, fluids."
        ),
    )


###############################################################################
# RxResponse
###############################################################################
class RxResponse(StrEnum):
    RESPONSE_OR_REMISSION = "RESPONSE_OR_REMISSION"
    PARTIAL_RESPONSE = "PARTIAL_RESPONSE"
    PRIMARY_NON_RESPONSE = "PRIMARY_NON_RESPONSE"
    LOSS_OF_RESPONSE = "LOSS_OF_RESPONSE"
    NONE_OF_THE_ABOVE = "NONE_OF_THE_ABOVE"


class RxResponseMention(SpanAugmentedMention):
    """
    Documented response of IBD disease activity to a specific medication.
    Response is attributed to the medication, not overall disease course.
    """

    rx_response: RxResponse = Field(
        RxResponse.NONE_OF_THE_ABOVE,
        description=(
            "IBD medication response for this medication. Choose one: "
            "RESPONSE_OR_REMISSION: documented improvement, clinical response, "
            "steroid-free remission, "
            "or sustained good control on this medication, with no later loss of effect noted; "
            "PARTIAL_RESPONSE: documented improvement but incomplete remission "
            "or persistent disease activity; "
            "PRIMARY_NON_RESPONSE: no meaningful initial response "
            "after an adequate induction or initial treatment trial; "
            "LOSS_OF_RESPONSE: initial response or remission followed later "
            "by recurrent symptoms, flare, "
            "active inflammation, dose escalation, switch, or discontinuation for active disease; "
            "NONE_OF_THE_ABOVE: response not mentioned, or not captured by these options."
        ),
    )


###############################################################################
# ADE(Adverse Drug Events)
#
#   For RxClass.ANTI_TNF: ADE(s) see Dr. Collen's study
#   https://pmc.ncbi.nlm.nih.gov/articles/PMC11369069/
#
###############################################################################
# INFECTION:
#   Serious or opportunistic infection, such as TB, sepsis, or pneumonia.
# CORTICOSTEROID_TOXICITY:
#   Steroid toxicity, such as Cushingoid features, growth suppression, bone loss,
#   adrenal/metabolic, ocular, mood, or behavioral effects.
# INFUSION_OR_HYPERSENSITIVITY_REACTION:
#   Infusion/injection reaction, allergy, anaphylaxis, serum sickness,
#   or delayed hypersensitivity.
# BLOOD:
#   Low WBC, bone marrow suppression, leukopenia, neutropenia, thrombocytopenia.
# LIVER:
#   Elevated liver enzymes, hepatotoxicity, or liver injury.
# SKIN:
#   Non-cancer skin toxicity, such as rash, psoriasis, eczema, or acne.
# PANCREAS:
#   Pancreatitis or pancreatic enzyme elevation.
# NEUROLOGIC:
#   Serious neurologic toxicity, such as demyelination, neuropathy, or seizure.
# KIDNEY:
#   Nephrotoxicity, nephritis, renal injury, or kidney dysfunction.
# CANCER:
#   Malignancy, lymphoma, or skin cancer.
# NONE_OF_THE_ABOVE:
#   No drug-attributed ADE documented, event is unclear, event is not
#   treatment-limiting, or event does not fit the categories above.
###############################################################################
class RxAdverseDrugEvent(StrEnum):
    """
    Adverse drug event category for IBD medications, scoped to events that
    plausibly drive a change in IBD therapy (discontinuation, switch, or
    escalation). Categories are intentionally broad and chart-review friendly.
    """

    INFECTION = "INFECTION"
    CORTICOSTEROID_TOXICITY = "CORTICOSTEROID_TOXICITY"
    INFUSION_OR_HYPERSENSITIVITY_REACTION = "INFUSION_OR_HYPERSENSITIVITY_REACTION"
    BLOOD = "BLOOD"
    LIVER = "LIVER"
    SKIN = "SKIN"
    PANCREAS = "PANCREAS"
    NEUROLOGIC = "NEUROLOGIC"
    KIDNEY = "KIDNEY"
    CANCER = "CANCER"
    NONE_OF_THE_ABOVE = "NONE_OF_THE_ABOVE"


class RxAdverseDrugEventMention(SpanAugmentedMention):
    """
    A mention of an adverse drug event (ADE) attributed to an IBD medication.

    Use only when the chart links the event to medication toxicity, intolerance,
    allergy, reaction, or complication. Do not classify ordinary IBD symptoms as
    ADEs unless the note documents them as medication-related.
    """

    ade: RxAdverseDrugEvent = Field(
        RxAdverseDrugEvent.NONE_OF_THE_ABOVE,
        description=(
            "Treatment-limiting ADE category for this IBD medication, "
            "when the note attributes the ADE to the drug. "
            "Choose one: "
            "INFECTION: serious/opportunistic infection, TB, sepsis, abscess, pneumonia; "
            "BLOOD: low WBC, leukopenia, neutropenia, anemia, thrombocytopenia, pancytopenia, "
            "or bone marrow suppression; "
            "LIVER: elevated liver enzymes, hepatitis, hepatotoxicity, or liver injury; "
            "PANCREAS: pancreatitis or pancreatic enzyme elevation; "
            "NEUROLOGIC: demyelination, neuropathy, seizure, PML, or severe neurologic toxicity; "
            "KIDNEY: nephrotoxicity, nephritis, renal injury, AKI, or kidney dysfunction; "
            "CORTICOSTEROID_TOXICITY: steroid-attributed toxicity such as Cushingoid features, "
            "stunting/linear growth suppression, osteopenia/osteoporosis/low bone density, "
            "striae, steroid acne, sleep disturbance, metabolic, ocular, "
            "or mood/behavioral effects; "
            "INFUSION_OR_HYPERSENSITIVITY_REACTION: infusion reaction, injection-site reaction, "
            "anaphylaxis, serum sickness, or acute allergic reaction; "
            "CANCER: malignancy, lymphoma, or skin cancer; "
            "SKIN: non-cancer skin toxicity, such as rash, psoriasis, eczema, alopecia, "
            "severe skin reaction, or acneiform eruption; "
            "NONE_OF_THE_ABOVE: no drug-attributed ADE, event is not treatment-limiting, "
            "or the ADE does not fit any category above. "
            "Skin cancer is CANCER, not SKIN. Steroid acne and steroid-induced striae are "
            "CORTICOSTEROID_TOXICITY, not SKIN. Acute drug-administration reactions are "
            "INFUSION_OR_HYPERSENSITIVITY_REACTION, not SKIN."
        ),
    )


###############################################################################
# RxAnnotation
###############################################################################
class RxAnnotation(BaseModel):
    """
    Medication or medication-class treatment context.

    The exact medication name, brand name, biosimilar, abbreviation, or class
    phrase should be captured in the supporting spans, especially in
    rx_class. All nested mentions should refer to the same medication
    or medication-class context when possible.
    """

    rx_class: RxClassMention
    rx_status: RxStatusMention
    rx_treatment_phase: RxTreatmentPhaseMention
    rx_start_date: RxStartDateMention
    rx_response: RxResponseMention
    rx_adverse_drug_events: list[RxAdverseDrugEventMention] = Field(
        default_factory=list,
        description=(
            "ADE(s) attributed to this medication or medication class. "
            "Create one mention per ADE category. Leave empty if no ADE is documented "
            "for this medication context."
        ),
    )


###############################################################################
# Aggregated Annotation and Mention Classes
#
# This is the top-level structure for the pydantic models used for IBD treatment annotations.
###############################################################################
class IbdTreatmentAnnotations(BaseModel):
    """
    Create one RxAnnotation per medication or medication-class context when possible.

    Medication class, status, treatment phase, response, start date, and adverse
    drug events should refer to the same medication or medication-class context.
    The exact medication name, brand name, biosimilar, abbreviation, or class phrase
    should be captured in the supporting spans when present.
    """

    rx_annotations: list[RxAnnotation] = Field(
        default_factory=list,
        description=(
            "Medication-level annotations for IBD medications mentioned in the chart. "
            "Include current, historical, planned, stopped, held, completed, or failed "
            "medications. Create separate RxAnnotation instances for separate medications."
        ),
    )

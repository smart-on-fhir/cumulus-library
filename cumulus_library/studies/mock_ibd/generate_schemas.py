#!/usr/bin/env python3

"""Define response models for the mock_ibd study, and generate the files derived from them

This is an experiment: can the generic clinical event atoms carry what the IBD study's own
diagnosis, surgery and treatment models do? Each event below only narrows `concept` to an IBD
vocabulary (and `adverse_event`, for medications). See README.md for the gaps found.
"""

import enum
import pathlib

import pydantic

from cumulus_library.builders import nlp
from cumulus_library.builders.nlp import clinical_events


###############################################################################
# Conditions: the IBD study's diagnosis.py
###############################################################################
class IbdCondition(enum.StrEnum):
    CD = "CD"
    UC = "UC"
    IBDU = "IBDU"
    IBD_NOS = "IBD_NOS"
    NONE_OF_THE_ABOVE = "NONE_OF_THE_ABOVE"


class IbdConditionConcept(clinical_events.ConceptMention):
    concept: IbdCondition = pydantic.Field(
        IbdCondition.NONE_OF_THE_ABOVE,
        description=(
            "CD: Crohn's disease, Crohn colitis, or regional enteritis; "
            "UC: ulcerative colitis, ulcerative proctitis, or ulcerative pancolitis; "
            "IBDU: IBD-unclassified, IBD-U, or indeterminate colitis; "
            "IBD_NOS: IBD with no subtype given, such as 'follow-up for IBD'; "
            "NONE_OF_THE_ABOVE: not IBD."
        ),
    )


class IbdConditionEvent(clinical_events.ConditionEvent):
    """A statement about an IBD diagnosis. event_date is the diagnosis date."""

    concept: IbdConditionConcept


class IbdConditionAnnotation(pydantic.BaseModel):
    """Every distinct statement about IBD in the note. Leave out other conditions."""

    events: list[IbdConditionEvent] = pydantic.Field(default_factory=list)


###############################################################################
# Procedures: the IBD study's surgery.py, plus the endoscopy that diagnosis.py dates
###############################################################################
class IbdProcedure(enum.StrEnum):
    COLECTOMY = "COLECTOMY"
    BOWEL_RESECTION = "BOWEL_RESECTION"
    STRICTUROPLASTY = "STRICTUROPLASTY"
    OSTOMY_OR_FECAL_DIVERSION = "OSTOMY_OR_FECAL_DIVERSION"
    PERIANAL_CROHNS_SURGERY = "PERIANAL_CROHNS_SURGERY"
    ENDOSCOPY = "ENDOSCOPY"
    NON_QUALIFYING_SURGERY = "NON_QUALIFYING_SURGERY"
    NONE_OF_THE_ABOVE = "NONE_OF_THE_ABOVE"


class IbdProcedureConcept(clinical_events.ConceptMention):
    concept: IbdProcedure = pydantic.Field(
        IbdProcedure.NONE_OF_THE_ABOVE,
        description=(
            "COLECTOMY: colectomy, proctocolectomy, or IPAA / J-pouch at any stage; "
            "BOWEL_RESECTION: ileocecectomy, ileocolic resection, or small bowel resection; "
            "STRICTUROPLASTY: strictureplasty (any technique); "
            "OSTOMY_OR_FECAL_DIVERSION: diverting ostomy, new ileostomy, colostomy, fecal "
            "diversion, or ostomy revision; "
            "PERIANAL_CROHNS_SURGERY: seton, perianal fistula surgery, or perianal abscess "
            "drainage in Crohn's disease; "
            "ENDOSCOPY: colonoscopy, sigmoidoscopy, upper endoscopy, or capsule endoscopy, with "
            "or without biopsy; "
            "NON_QUALIFYING_SURGERY: ostomy reversal, or surgery unrelated to IBD such as "
            "appendectomy; "
            "NONE_OF_THE_ABOVE: not a surgery or endoscopy."
        ),
    )


class IbdProcedureEvent(clinical_events.ProcedureEvent):
    """A surgery or endoscopy. AFFIRMED means it was done, HYPOTHETICAL that it's planned."""

    concept: IbdProcedureConcept


class IbdProcedureAnnotation(pydantic.BaseModel):
    """Every distinct surgery or endoscopy in the note."""

    events: list[IbdProcedureEvent] = pydantic.Field(default_factory=list)


###############################################################################
# Medications: the IBD study's treatment.py (version 8)
###############################################################################
class IbdDrugClass(enum.StrEnum):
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


class IbdMedicationConcept(clinical_events.MedicationConceptMention):
    concept: IbdDrugClass = pydantic.Field(
        IbdDrugClass.NONE_OF_THE_ABOVE,
        description=(
            "Pharmacologic class. "
            "ANTI_TNF: infliximab/Remicade and biosimilars (Inflectra, Renflexis, Avsola), "
            "Zymfentra, adalimumab/Humira and biosimilars (Hyrimoz, Hadlima, Cyltezo, Yusimry, "
            "Amjevita), golimumab/Simponi, certolizumab/Cimzia; "
            "ANTI_INTERLEUKIN: ustekinumab/Stelara and biosimilars (Starjemza), "
            "risankizumab/Skyrizi, mirikizumab/Omvoh, guselkumab/Tremfya; "
            "ANTI_INTEGRIN: vedolizumab/Entyvio, natalizumab/Tysabri; "
            "AMINOSALICYLATE: mesalamine/5-ASA (Pentasa, Lialda, Apriso, Asacol, Delzicol, "
            "Rowasa, Canasa), sulfasalazine, balsalazide, olsalazine; "
            "CORTICOSTEROID: prednisone, prednisolone/Orapred, methylprednisolone/Solu-Medrol, "
            "hydrocortisone/Solu-Cortef, dexamethasone, budesonide; "
            "IMMUNOMODULATOR: azathioprine/Imuran, mercaptopurine/6-MP, thioguanine, "
            "methotrexate, tacrolimus, cyclosporine; "
            "JAK_INHIBITOR: tofacitinib/Xeljanz, upadacitinib/Rinvoq, filgotinib/Jyseleca; "
            "S1P_MODULATOR: ozanimod/Zeposia, etrasimod/Velsipity; "
            "EXCLUSIVE_ENTERAL_NUTRITION: complete liquid formula as the SOLE nutrition to induce "
            "Crohn remission ('EEN', 'formula only'), not supplements or partial feeds; "
            "NONE_OF_THE_ABOVE: any other drug, or one of these given for something other than IBD "
            "(such as methotrexate for arthritis)."
        ),
    )


class IbdAdverseEvent(enum.StrEnum):
    INFECTION = "INFECTION"
    INFUSION_OR_INJECTION_REACTION = "INFUSION_OR_INJECTION_REACTION"
    MALIGNANCY = "MALIGNANCY"
    HEPATIC_OR_PANCREATIC = "HEPATIC_OR_PANCREATIC"
    CYTOPENIA = "CYTOPENIA"
    CORTICOSTEROID_TOXICITY = "CORTICOSTEROID_TOXICITY"
    CARDIOVASCULAR_OR_THROMBOTIC = "CARDIOVASCULAR_OR_THROMBOTIC"
    OTHER_TREATMENT_LIMITING = "OTHER_TREATMENT_LIMITING"
    NONE_OF_THE_ABOVE = "NONE_OF_THE_ABOVE"


class IbdAdverseEventMention(clinical_events.AdverseEventMention):
    """An adverse event that the note attributes to this drug, and that limited treatment."""

    adverse_event: IbdAdverseEvent = pydantic.Field(
        IbdAdverseEvent.NONE_OF_THE_ABOVE,
        description=(
            "INFECTION: serious or opportunistic infection; "
            "INFUSION_OR_INJECTION_REACTION: infusion or injection-site reaction, "
            "hypersensitivity, anaphylaxis, serum sickness; "
            "MALIGNANCY: any cancer; "
            "HEPATIC_OR_PANCREATIC: elevated liver enzymes, hepatitis, pancreatitis; "
            "CYTOPENIA: leukopenia, neutropenia, anemia, thrombocytopenia; "
            "CORTICOSTEROID_TOXICITY: Cushingoid features, growth suppression, low bone density, "
            "mood or metabolic effects; "
            "CARDIOVASCULAR_OR_THROMBOTIC: MACE, VTE, DVT, PE; "
            "OTHER_TREATMENT_LIMITING: any other drug-attributed event that limited treatment; "
            "NONE_OF_THE_ABOVE: no such event."
        ),
    )


class IbdMedicationEvent(clinical_events.MedicationEvent):
    """One action on one IBD drug. event_date is the date of that action."""

    concept: IbdMedicationConcept
    adverse_event: IbdAdverseEventMention


class IbdMedicationAnnotation(pydantic.BaseModel):
    """
    Every distinct action on an IBD drug in the note. A drug that was started and later stopped is
    two events. Leave out drugs that aren't for IBD.
    """

    events: list[IbdMedicationEvent] = pydantic.Field(default_factory=list)


BASE_DIR = pathlib.Path(__file__).parent
SCHEMA_MAP = {
    BASE_DIR / "schemas/condition.json": IbdConditionAnnotation,
    BASE_DIR / "schemas/procedure.json": IbdProcedureAnnotation,
    BASE_DIR / "schemas/medication.json": IbdMedicationAnnotation,
}
SUMMARY_MAP = {
    BASE_DIR / "summaries/condition.txt": IbdConditionAnnotation,
    BASE_DIR / "summaries/procedure.txt": IbdProcedureAnnotation,
    BASE_DIR / "summaries/medication.txt": IbdMedicationAnnotation,
}


if __name__ == "__main__":
    nlp.write_artifacts(schema_map=SCHEMA_MAP, summary_map=SUMMARY_MAP)  # pragma: no cover

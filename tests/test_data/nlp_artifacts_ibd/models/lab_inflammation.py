from pydantic import BaseModel

from tests.test_data.nlp_artifacts_ibd.models.lab_base import LabBaseMention


# ---------------------------------------------------------------------------
# Primary inflammatory biomarkers for IBD
# ---------------------------------------------------------------------------
class CalprotectinMention(LabBaseMention):
    """
    Fecal calprotectin. Neutrophil-derived protein measured in stool;
    elevated levels indicate intestinal inflammation. Common units are
    ug/g or mg/kg of stool. Capture the reported value and unit verbatim.
    """

    pass


class CRPMention(LabBaseMention):
    """
    C-reactive protein. Acute-phase reactant. Standard CRP and high-
    sensitivity CRP (hs-CRP) are both in scope; capture the reported
    value and unit as given. Do not distinguish hs-CRP at this layer.
    """

    pass


class ESRMention(LabBaseMention):
    """
    Erythrocyte sedimentation rate. Non-specific marker of inflammation,
    typically reported in mm/hr.
    """

    pass


# ---------------------------------------------------------------------------
# Annotation
# ---------------------------------------------------------------------------
class IbdInflammationLabAnnotation(BaseModel):
    """
    IBD specific laboratory tests

    * calprotectin: Fecal neutrophil-derived protein; most sensitive non-invasive screen for
      intestinal inflammation.
    * crp: Systemic acute-phase reactant; correlates with inflammatory burden, especially in
      Crohn's disease.
    * esr: Nonspecific inflammatory marker; corroborates CRP and tracks with overall disease
      activity.
    """

    calprotectin: CalprotectinMention
    crp: CRPMention
    esr: ESRMention

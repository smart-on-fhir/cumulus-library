from enum import StrEnum

from pydantic import BaseModel, Field

from cumulus_library.builders.nlp import SpanAugmentedMention

# Mayo subscore: 0-3 each
MAYO_SUBSCORE_MIN = 0
MAYO_SUBSCORE_MAX = 3

# ---------- Stool Frequency ----------


class MayoScoreStoolFrequencyMention(SpanAugmentedMention):
    """Stool frequency subscore (relative to patient's normal)."""

    score: int | None = Field(
        None,
        ge=MAYO_SUBSCORE_MIN,
        le=MAYO_SUBSCORE_MAX,
        description=(
            "0 = normal number of stools; "
            "1 = 1-2 stools/day more than normal; "
            "2 = 3-4 stools/day more than normal; "
            "3 = 5+ stools/day more than normal"
        ),
    )
    stools_per_day: int | None = Field(None, description="Reported stools per day, if documented")
    increase_over_baseline: int | None = Field(
        None, description="Stools per day above patient's normal baseline, if documented"
    )


# ---------- Rectal Bleeding ----------


class MayoScoreRectalBleedingMention(SpanAugmentedMention):
    """Rectal bleeding subscore (most severe over the day)."""

    score: int | None = Field(
        None,
        ge=MAYO_SUBSCORE_MIN,
        le=MAYO_SUBSCORE_MAX,
        description=(
            "0 = no blood seen; "
            "1 = streaks of blood with stool less than half the time; "
            "2 = obvious blood with stool most of the time; "
            "3 = blood alone passed"
        ),
    )


# ---------- Endoscopy ----------


class MayoScoreEndoscopyMention(SpanAugmentedMention):
    """Mayo endoscopic findings subscore."""

    score: int | None = Field(
        None,
        ge=MAYO_SUBSCORE_MIN,
        le=MAYO_SUBSCORE_MAX,
        description=(
            "0 = normal or inactive disease; "
            "1 = mild disease (erythema, decreased vascular pattern, mild friability); "
            "2 = moderate disease "
            "(marked erythema, absent vascular pattern, friability, erosions); "
            "3 = severe disease (spontaneous bleeding, ulceration)"
        ),
    )


# ---------- Physician Global Assessment (PGA) ----------
# Modified mayo drops PGA this because it can be too subjective / hard to reproduce.


class MayoScorePhysicianGlobalAssessmentMention(SpanAugmentedMention):
    """Mayo Physician Global Assessment (PGA)."""

    score: int | None = Field(
        None,
        ge=MAYO_SUBSCORE_MIN,
        le=MAYO_SUBSCORE_MAX,
        description="0 = normal; 1 = mild disease; 2 = moderate disease; 3 = severe disease",
    )


# ---------- Mayo Score Variant ----------


class MayoScoreVariant(StrEnum):
    FULL_MAYO = "FULL_MAYO"
    PARTIAL_MAYO = "PARTIAL_MAYO"
    MODIFIED_MAYO = "MODIFIED_MAYO"
    NONE_OF_THE_ABOVE = "NONE_OF_THE_ABOVE"


class MayoScoreVariantMention(SpanAugmentedMention):
    score_variant: MayoScoreVariant | None = Field(
        MayoScoreVariant.NONE_OF_THE_ABOVE,
        description=(
            "full_mayo = all 4 components; "
            "partial_mayo = stool freq + bleeding + PGA (no endoscopy); "
            "modified_mayo = stool freq + bleeding + endoscopy (friability excluded from endo=1)"
        ),
    )


# ---------- Mayo Score Reported ----------


class MayoScoreTotalMention(SpanAugmentedMention):
    reported_total_score: int | None = Field(
        None,  # Default assume no Mayo Score was mentioned
        ge=0,  # >= 0  min mayo score
        le=12,  # <= 12 max mayo score
        description="Total Mayo score as explicitly stated in the note, if any",
    )


# ---------- Annotation  ----------


class IbdMayoScoreAnnotation(BaseModel):
    """
    Full Mayo Score for ulcerative colitis disease activity.
    Total Score = stool frequency + rectal bleeding + endoscopy + PGA (range 0-12).

    total_score: Explicitly stated Mayo Score total score reported in the note.
    Subscores are calculated from the following variables:

    1. stool_frequency: Number of stools per day above normal for the patient (0-3).
    2. rectal_bleeding: Severity of rectal bleeding observed by the patient (0-3).
    3. endoscopy: Mucosal appearance on endoscopy (0-3); feeds the Mayo endoscopic subscore.
    4. physician_global_assessment: Clinician's overall assessment of disease activity (0-3).

    score_variant: Which Mayo variant is referenced.
    Different Mayo Score variants use different subscores.
    * full_mayo =
        all 4 components;
    * partial_mayo =
        stool_frequency + rectal_bleeding + physician_global_assessment (no endoscopy); "
    * modified_mayo =
        stool_frequency + rectal_bleeding + endoscopy (friability excluded from endo=1)"
    """

    score_variant: MayoScoreVariantMention
    total_score: MayoScoreTotalMention
    stool_frequency: MayoScoreStoolFrequencyMention
    rectal_bleeding: MayoScoreRectalBleedingMention
    endoscopy: MayoScoreEndoscopyMention
    physician_global_assessment: MayoScorePhysicianGlobalAssessmentMention

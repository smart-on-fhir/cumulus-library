"""
Parity test: the library's artifact generators must reproduce the IBD study's checked-in files.

The IBD study generated these with its own create_schema.py and create_model_summary.py, so this
ensures that moving those scripts into the library changed nothing, byte for byte.
"""

import pathlib

import pytest

from cumulus_library.builders import nlp
from tests.test_data.nlp_artifacts_ibd.models import lab_inflammation, mayo_score, treatment

DATA = pathlib.Path(__file__).parents[2] / "test_data/nlp_artifacts_ibd"

# The same (model, filename) pairs as IBD's create_schema.make() and create_model_summary.make()
SCHEMA_MAP = {
    DATA / "schemas/ibd-treatment-annotation.json": treatment.IbdTreatmentAnnotations,
    DATA / "schemas/ibd-mayo-score-annotation.json": mayo_score.IbdMayoScoreAnnotation,
    DATA / "schemas/ibd-inflammation-lab-annotation.json": (
        lab_inflammation.IbdInflammationLabAnnotation
    ),
}
SUMMARY_MAP = {
    DATA / "summaries/treatment_summary.txt": treatment.IbdTreatmentAnnotations,
    DATA / "summaries/mayo_score_summary.txt": mayo_score.IbdMayoScoreAnnotation,
    DATA / "summaries/inflammation_lab_summary.txt": lab_inflammation.IbdInflammationLabAnnotation,
}


@pytest.mark.parametrize("path", SCHEMA_MAP, ids=lambda p: p.name)
def test_json_schema_matches_ibd(path):
    # Compare bytes, not text, so that line endings and the (absent) trailing newline count too
    assert nlp.render_json_schema(SCHEMA_MAP[path]).encode() == path.read_bytes()


@pytest.mark.parametrize("path", SUMMARY_MAP, ids=lambda p: p.name)
def test_model_summary_matches_ibd(path):
    assert nlp.render_model_summary(SUMMARY_MAP[path]).encode() == path.read_bytes()


def test_ibd_artifacts_are_not_stale():
    assert nlp.stale_artifacts(schema_map=SCHEMA_MAP, summary_map=SUMMARY_MAP) == []


def test_write_artifacts_reproduces_ibd_files(tmp_path):
    """Writing to a fresh directory gives the same bytes IBD checked in"""
    schema_map = {tmp_path / path.name: model for path, model in SCHEMA_MAP.items()}
    summary_map = {tmp_path / path.name: model for path, model in SUMMARY_MAP.items()}

    written = nlp.write_artifacts(schema_map=schema_map, summary_map=summary_map)

    assert sorted(written) == sorted([*schema_map, *summary_map])
    for original in [*SCHEMA_MAP, *SUMMARY_MAP]:
        assert (tmp_path / original.name).read_bytes() == original.read_bytes()


@pytest.mark.parametrize("kind", ["schema_map", "summary_map"])
def test_stale_check_detects_changes(tmp_path, kind):
    """Guards the tests above against passing vacuously (say, comparing something to itself)"""
    artifact_map = SCHEMA_MAP if kind == "schema_map" else SUMMARY_MAP
    [path] = [p for p, model in artifact_map.items() if model is mayo_score.IbdMayoScoreAnnotation]

    # The wrong model for a file
    wrong_model = {path: treatment.IbdTreatmentAnnotations}
    assert nlp.stale_artifacts(**{kind: wrong_model}) == [path]

    # A file edited by hand, by a single character
    edited = tmp_path / path.name
    edited.write_text(path.read_text().replace("Mayo", "Mayo!", 1))
    assert nlp.stale_artifacts(**{kind: {edited: mayo_score.IbdMayoScoreAnnotation}}) == [edited]

    # A file never generated
    missing = tmp_path / "missing"
    assert nlp.stale_artifacts(**{kind: {missing: mayo_score.IbdMayoScoreAnnotation}}) == [missing]

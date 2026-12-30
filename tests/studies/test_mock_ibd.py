"""Tests for mock_ibd"""

import pathlib
from unittest import mock

import duckdb
import pytest

from cumulus_library import cli
from cumulus_library.builders import nlp
from cumulus_library.builders.nlp.providers import claude_schema
from cumulus_library.studies import mock_ibd
from cumulus_library.studies.mock_ibd import generate_schemas
from tests import nlp_utils
from tests.conftest import duckdb_args

NOTE = (
    "Crohn's disease diagnosed March 2021 at an outside hospital, now in remission. "
    "Mother has ulcerative colitis. "
    "Stopped Remicade 2022-05-10 due to infusion reaction. Plan to start Stelara. "
    "Underwent ileocecectomy in 2021. Denies prior colectomy."
)

DEFAULTS = {
    "concept": {},
    "assertion": {"assertion": "AFFIRMED"},
    "experiencer": {"experiencer": "PATIENT"},
    "time_relation": {"time_relation": "NOT_MENTIONED"},
    "event_date": {"event_date": None},
    "care_setting": {"care_setting": "NOT_MENTIONED"},
}
CONDITION_DEFAULTS = DEFAULTS | {
    "clinical_status": {"clinical_status": "NOT_MENTIONED"},
    "severity": {"severity": "NOT_MENTIONED"},
    "diagnostic_basis": {"diagnostic_basis": "NOT_MENTIONED"},
}
PROCEDURE_DEFAULTS = DEFAULTS | {"finding": {}}
MEDICATION_DEFAULTS = DEFAULTS | {
    "medication_action": {"medication_action": "MENTION"},
    "change_reason": {"change_reason": "NOT_MENTIONED"},
    "adverse_event": {"adverse_event": "NONE_OF_THE_ABOVE"},
    "dose": {},
}


def make_event(defaults: dict, **attributes: tuple[str, dict]) -> dict:
    """Fills in an LLM answer for one event, from {attribute: (quote, values)}"""
    event = {name: {"has_mention": False, "spans": [], **v} for name, v in defaults.items()}
    for name, (quote, values) in attributes.items():
        event[name] = {"has_mention": True, "spans": [quote], **values}
    return event


CONDITIONS = [
    make_event(
        CONDITION_DEFAULTS,
        concept=("Crohn's disease", {"concept": "CD"}),
        event_date=("March 2021", {"event_date": "2021-03"}),
        care_setting=("at an outside hospital", {"care_setting": "ELSEWHERE"}),
        clinical_status=("now in remission", {"clinical_status": "REMISSION"}),
    ),
    make_event(
        CONDITION_DEFAULTS,
        concept=("ulcerative colitis", {"concept": "UC"}),
        experiencer=("Mother has ulcerative colitis", {"experiencer": "FAMILY"}),
    ),
]
PROCEDURES = [
    make_event(
        PROCEDURE_DEFAULTS,
        concept=("ileocecectomy", {"concept": "BOWEL_RESECTION"}),
        event_date=("in 2021", {"event_date": "2021"}),
    ),
    make_event(
        PROCEDURE_DEFAULTS,
        concept=("colectomy", {"concept": "COLECTOMY"}),
        assertion=("Denies prior colectomy", {"assertion": "NEGATED"}),
    ),
]
MEDICATIONS = [
    make_event(
        MEDICATION_DEFAULTS,
        concept=("Remicade", {"concept": "ANTI_TNF", "drug_name": "Remicade"}),
        event_date=("2022-05-10", {"event_date": "2022-05-10"}),
        medication_action=("Stopped Remicade", {"medication_action": "STOP"}),
        change_reason=("due to infusion reaction", {"change_reason": "ADVERSE_EVENT"}),
        adverse_event=("infusion reaction", {"adverse_event": "INFUSION_OR_INJECTION_REACTION"}),
    ),
    make_event(
        MEDICATION_DEFAULTS,
        concept=("Stelara", {"concept": "ANTI_INTERLEUKIN", "drug_name": "Stelara"}),
        assertion=("Plan to start Stelara", {"assertion": "HYPOTHETICAL"}),
        medication_action=("start Stelara", {"medication_action": "START"}),
    ),
]


def test_artifacts_are_current():
    """The checked-in schemas and summaries match the models in generate_schemas.py"""
    assert (
        nlp.stale_artifacts(
            schema_map=generate_schemas.SCHEMA_MAP, summary_map=generate_schemas.SUMMARY_MAP
        )
        == []
    )


@pytest.mark.parametrize("model", generate_schemas.SCHEMA_MAP.values())
def test_schemas_fit_claude_limits(model):
    assert claude_schema.check_limits(claude_schema.transform_schema(model)) is None


def create_ibd_tables(db: duckdb.DuckDBPyConnection, rows: list[tuple[str, str, str, int]]):
    """Makes the IBD study tables that the cohort reads, from (task, patient, note, tier) rows"""
    for task in ("diagnosis", "surgery", "medication"):
        db.execute(
            f"CREATE TABLE ibd__sample_task_{task} "
            "(subject_ref VARCHAR, note_ref VARCHAR, tier INTEGER)"
        )
    for task, patient, note, tier in rows:
        db.execute(
            f"INSERT INTO ibd__sample_task_{task} VALUES (?, ?, ?)",
            [f"Patient/{patient}", f"DiagnosticReport/{note}", tier],
        )


def test_cohort_sampling():
    rows = []
    for patient in range(8):
        for note in range(5):
            for task in ("diagnosis", "surgery", "medication"):
                rows.append((task, patient, f"{patient}-{task}-{note}", 1))
    # Not eligible: no surgery at all, and surgery that is only a tier 2 candidate
    rows += [(task, "no-surgery", "a", 1) for task in ("diagnosis", "medication")]
    rows += [(task, "tier-two", "b", 1) for task in ("diagnosis", "medication")]
    rows += [("surgery", "tier-two", "b", 2)]
    # One more eligible patient, whose single note is a candidate for everything
    rows += [(task, "one-note", "c", 1) for task in ("diagnosis", "surgery", "medication")]

    sql = pathlib.Path(mock_ibd.__file__).parent.joinpath("select_cohort.sql").read_text("utf8")
    samples = []
    for ordered_rows in (rows, list(reversed(rows))):
        db = duckdb.connect()
        # The library's DuckDB backend provides this one, to match Athena
        db.create_function("to_utf8", lambda x: x, ["VARCHAR"], "VARCHAR")
        create_ibd_tables(db, ordered_rows)
        db.execute(sql)
        samples.append(db.execute("SELECT * FROM mock_ibd__cohort ORDER BY note_ref").fetchall())

    assert samples[0] == samples[1]  # the same sample, no matter how rows are stored
    patients = {row[0] for row in samples[0]}
    assert len(patients) == 5
    assert patients.isdisjoint({"Patient/no-surgery", "Patient/tier-two"})
    assert len({row[1] for row in samples[0]}) == len(samples[0])  # one row per note
    for index in (2, 3, 4):  # the selected_for_* columns
        for patient in patients:
            selected = sum(row[index] for row in samples[0] if row[0] == patient)
            assert selected == (1 if patient == "Patient/one-note" else 3)


@pytest.mark.xdist_group(name="nlp_builder")
@mock.patch("openai.OpenAI")
def test_full_build(mock_client, tmp_path, mock_cache_dir):
    with open(f"{tmp_path}/dxr.ndjson", "w", encoding="utf8") as f:
        nlp_utils.add_dxr("1", NOTE, f)
        nlp_utils.add_dxr("2", "Not in the cohort", f)

    with duckdb.connect(f"{tmp_path}/duck.db") as db:
        create_ibd_tables(
            db, [(task, "a", "1", 1) for task in ("diagnosis", "surgery", "medication")]
        )

    model = nlp_utils.MockModel(mock_client, make_codebook=False)
    model.mock_openai_response(
        [{"events": CONDITIONS}, {"events": PROCEDURES}, {"events": MEDICATIONS}]
    )
    build_args = duckdb_args(
        ["build", "-t", "mock_ibd", str(tmp_path), "--note-dir", str(tmp_path), *model.cli_args()],
        tmp_path,
    )
    cli.main(cli_args=build_args)

    db = duckdb.connect(f"{tmp_path}/duck.db")

    # Each attribute kept the position of its own quote
    result = db.execute("SELECT result FROM mock_ibd__nlp_medication_gpt_oss_120b").fetchall()
    assert len(result) == 1  # just the note in the cohort
    stopped = result[0][0]["events"][0]
    for name, quote in {
        "concept": "Remicade",
        "medication_action": "Stopped Remicade",
        "change_reason": "due to infusion reaction",
        "adverse_event": "infusion reaction",
    }.items():
        start = NOTE.index(quote)
        assert stopped[name]["spans"] == [[start, start + len(quote)]]
    assert stopped["dose"] == {"has_mention": False, "spans": []}

    conditions = db.execute("""
        SELECT concept, experiencer, care_setting, event_date, event_date_iso,
            event_date_precision, is_patient_fact, clinical_status
        FROM mock_ibd__llm_condition_wide ORDER BY concept
    """).fetchall()
    assert conditions == [
        ("CD", "PATIENT", "ELSEWHERE", "2021-03", "2021-03-01", "MONTH", True, "REMISSION"),
        ("UC", "FAMILY", "NOT_MENTIONED", None, None, None, False, "NOT_MENTIONED"),
    ]

    procedures = db.execute("""
        SELECT concept, assertion, event_date_iso, event_date_precision, is_patient_fact
        FROM mock_ibd__llm_procedure_wide ORDER BY concept
    """).fetchall()
    assert procedures == [
        ("BOWEL_RESECTION", "AFFIRMED", "2021-01-01", "YEAR", True),
        ("COLECTOMY", "NEGATED", None, None, False),
    ]

    medications = db.execute("""
        SELECT drug_name, medication_action, change_reason, adverse_event, event_date_precision,
            is_patient_fact
        FROM mock_ibd__llm_medication_wide ORDER BY drug_name
    """).fetchall()
    assert medications == [
        ("Remicade", "STOP", "ADVERSE_EVENT", "INFUSION_OR_INJECTION_REACTION", "DAY", True),
        ("Stelara", "START", "NOT_MENTIONED", "NONE_OF_THE_ABOVE", None, False),
    ]

    # Highlights are per attribute, and skip attributes with no wording in the note
    highlights = db.execute("""
        SELECT label, sublabel_name, sublabel_value, span
        FROM mock_ibd__llm_procedure_highlights
        WHERE sublabel_name != 'Concept' ORDER BY sublabel_name
    """).fetchall()
    denied = NOTE.index("Denies prior colectomy")
    dated = NOTE.index("in 2021")
    assert highlights == [
        ("Procedure Context", "Assertion", "NEGATED", f"{denied}:{denied + 22}"),
        ("Procedure Context", "Date", "2021", f"{dated}:{dated + 7}"),
    ]

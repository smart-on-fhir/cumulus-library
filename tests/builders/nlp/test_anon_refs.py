"""Tests for anonymizing the references of an NLP row"""

import types

import cumulus_fhir_support as cfs
import pytest

from cumulus_library.builders.nlp import driver

SALT = bytes.fromhex("aabbccdd")
ANON_P1 = f"Patient/{cfs.anon_id('p1', SALT)}"
ALREADY_ANON = f"Patient/{'ab' * 32}"


def convert(refs: list[str | None]) -> list[str | None]:
    # Only the salt is needed, so there's no need to build a whole note pool
    pool = types.SimpleNamespace(_config=types.SimpleNamespace(salt=SALT))
    return driver.NlpNotePool._convert_to_anon_ids(pool, refs)


def test_relative_ref_is_anonymized():
    assert convert(["Patient/p1"]) == [ANON_P1]


@pytest.mark.parametrize(
    "ref",
    [
        "https://example.org/fhir/Patient/p1",
        "http://example.org/Patient/p1",
        "https://example.org/fhir/Patient/p1/_history/3",
        "https://example.org/fhir/Patient/p1?_format=json",
        "https://example.org/a/b/c/Patient/p1",
    ],
)
def test_absolute_ref_gets_the_same_id_as_the_relative_one(ref):
    # Used to come out as a mangled "https:/<hash>" instead
    assert convert([ref]) == [ANON_P1]


def test_already_anonymized_refs_are_kept():
    assert convert([ALREADY_ANON]) == [ALREADY_ANON]


def test_absolute_ref_with_an_anonymized_id_becomes_relative():
    assert convert([f"https://example.org/fhir/{ALREADY_ANON}"]) == [ALREADY_ANON]


@pytest.mark.parametrize(
    "ref",
    [
        "https://example.org",
        "https://example.org/",
        "https://example.org/Patient",
        "#contained",
        "urn:uuid:53fefa32-fcbb-4ff8-8a92-55ee120877b7",
        "Patient",
    ],
)
def test_refs_with_no_type_and_id_are_dropped(ref):
    assert convert([ref]) == [None]


def test_none_stays_none():
    assert convert([None, "Patient/p1"]) == [None, ANON_P1]


def test_several_refs_at_once():
    refs = ["Patient/p1", "https://example.org/fhir/Encounter/e1", None]
    assert convert(refs) == [ANON_P1, f"Encounter/{cfs.anon_id('e1', SALT)}", None]

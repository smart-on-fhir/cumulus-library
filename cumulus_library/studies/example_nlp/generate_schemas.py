#!/usr/bin/env python3

"""Define schemas for the example_nlp study"""

import pathlib

import pydantic

from cumulus_library.builders import nlp


class AgeMention(pydantic.BaseModel):
    has_mention: bool | None = pydantic.Field(None)
    spans: list[str] = pydantic.Field(default_factory=list, description="Supporting text spans")
    age: int | None = pydantic.Field(None, description="The age of the patient")


class RaceMention(pydantic.BaseModel):
    has_mention: bool | None = pydantic.Field(None)
    spans: list[str] = pydantic.Field(default_factory=list, description="Supporting text spans")
    race: str | None = pydantic.Field(None, description="The race of the patient")


BASE_DIR = pathlib.Path(__file__).parent
SCHEMA_MAP = {
    BASE_DIR / "age.json": AgeMention,
    BASE_DIR / "race.json": RaceMention,
}


if __name__ == "__main__":
    nlp.write_artifacts(schema_map=SCHEMA_MAP)  # pragma: no cover

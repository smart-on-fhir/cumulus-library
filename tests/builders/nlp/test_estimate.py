"""
Tests for NLP cost estimation (--nlp-estimate): a dry run that counts tokens instead of calling
a model.
"""

import contextlib
import io
import os
import pathlib
from unittest import mock

import duckdb
import pytest

from cumulus_library import cli, errors, note_utils, study_manifest
from cumulus_library.actions import builder
from cumulus_library.builders import nlp_builder
from cumulus_library.builders.nlp import driver, estimate, models, providers
from tests import conftest, nlp_utils
from tests.nlp_utils import add_dxr

# 30 characters, so exactly 10 tokens at three characters per token
SYSTEM_PROMPT = "x" * 30


def make_config(
    model: str = "claude-sonnet55",
    provider: str | None = "bedrock",
    *,
    response_tokens: int = 100,
    batching: bool = False,
) -> note_utils.NlpConfig:
    return note_utils.NlpConfig(
        {
            "nlp_model": model,
            "nlp_provider": provider,
            "target": "example_nlp",
            "batch_nlp": batching,
            "dev": True,
            "nlp_estimate": True,
            "nlp_response_avg_token_size": response_tokens,
        }
    )


def write_notes(tmp_path) -> note_utils.NoteSource:
    with open(f"{tmp_path}/dxr.ndjson", "w", encoding="utf8") as f:
        add_dxr("1", None, f)  # no text, so never considered
        add_dxr("2", "hello world", f)  # 11 chars -> 4 tokens
        add_dxr("3", "has fever", f)  # 9 chars -> 3 tokens
        add_dxr("4", "has fever and cold", f)  # 18 chars -> 6 tokens
    return note_utils.NoteSource([tmp_path])


def make_study(tmp_path, files: list[str]) -> pathlib.Path:
    """Writes a minimal study, whose only stage builds these files, and returns its dir."""
    study_dir = tmp_path / "study"
    study_dir.mkdir()
    manifest = {
        "study_prefix": "est",
        "stages": {"default": [{"type": "build:serial", "files": files}]},
    }
    conftest.write_toml(study_dir, manifest)
    return study_dir


def study_tables(study_config) -> set[str]:
    """Tables a study made (the mock db comes preloaded with FHIR and etl__ tables)."""
    rows = study_config.db.cursor().execute("SHOW TABLES").fetchall()
    return {row[0] for row in rows if row[0].startswith(("est__", "example_nlp__"))}


def run_estimate(tmp_path, study_config, nlp_config) -> tuple[estimate.NlpEstimate, str]:
    workflow_path = nlp_utils.make_workflow(
        tmp_path,
        {
            "filtered": {"select_by_word": ["fever"], "reject_by_word": ["cold"]},
            "all": {},
        },
        shared={"system_prompt": SYSTEM_PROMPT},
    )
    builder = nlp_builder.NlpBuilder(
        toml_config_path=workflow_path, notes=write_notes(tmp_path), nlp_config=nlp_config
    )
    output = io.StringIO()
    with contextlib.redirect_stdout(output):
        result = builder.estimate_cost(study_config)
    return result, nlp_utils.strip_trailing_whitespace(output.getvalue())


def test_count_tokens_rounds_up():
    assert estimate.count_tokens("") == 0
    assert estimate.count_tokens("abc") == 1
    assert estimate.count_tokens("abcd") == 2


@mock.patch("openai.OpenAI")
@mock.patch("boto3.client")
def test_estimate_counts_like_a_real_run(mock_boto, mock_openai, tmp_path, mock_db_config):
    result, output = run_estimate(tmp_path, mock_db_config, make_config())

    # Filters apply exactly as in a real run, and every considered note gets a response
    assert result.available == 4
    assert result.had_text == 3
    assert result.notes == {"filtered": 1, "all": 3}
    assert result.tokens == {
        "filtered": providers.TokenStats(new_input_tokens=13, output_tokens=100),
        "all": providers.TokenStats(new_input_tokens=43, output_tokens=300),
    }
    assert result.total_notes == 4
    assert result.total_tokens == providers.TokenStats(new_input_tokens=56, output_tokens=400)

    # Every input token is billed as new input (no caching discount)
    prices = models.bedrock.MODELS["claude-sonnet55"].prices
    expected = (56 * prices.new_input_tokens + 400 * prices.output_tokens) / 1000
    assert result.cost(result.total_tokens) == pytest.approx(expected)
    assert "Worst-case NLP cost estimate (claude-sonnet55 on bedrock)" in output
    assert "every considered note gets a 100-token response" in output

    # A dry run never talks to a model or writes anything
    mock_boto.assert_not_called()
    mock_openai.assert_not_called()
    assert study_tables(mock_db_config) == set()


def test_estimate_renders_system_prompt_once_per_task(tmp_path, mock_db_config):
    with mock.patch.object(
        driver, "render_system_prompt", wraps=driver.render_system_prompt
    ) as mock_render:
        result, _output = run_estimate(tmp_path, mock_db_config, make_config())
    assert result.total_notes == 4
    assert mock_render.call_count == 2  # once per table, not per note


@pytest.mark.parametrize("model,provider", [("gpt4o", "azure"), ("gpt-oss-120b", "bedrock")])
def test_estimate_batch_pricing(tmp_path, mock_db_config, model, provider):
    config = make_config(model, provider, batching=True)
    result, output = run_estimate(tmp_path, mock_db_config, config)
    assert result.prices.multiplier == 0.5
    assert "batch pricing (0.5x)" in output


@pytest.mark.parametrize("model,warned", [("gpt4o", True), ("gpt6-luna", False)])
def test_estimate_warns_for_deprecated_models(tmp_path, mock_db_config, model, warned):
    _result, output = run_estimate(tmp_path, mock_db_config, make_config(model, "azure"))
    assert ("NLP model deprecation notice" in output) == warned


@pytest.mark.parametrize("provider", ["local", None])
def test_estimate_local_has_no_cost(tmp_path, mock_db_config, provider):
    result, output = run_estimate(tmp_path, mock_db_config, make_config("gpt-oss-120b", provider))
    assert result.prices is None
    assert result.cost(result.total_tokens) is None
    assert result.total_tokens.new_input_tokens == 56  # tokens are still counted
    assert "n/a" in output
    assert "local models have no per-token cost" in output


@pytest.mark.parametrize(
    "model,provider", [("gpt-oss-120b", "azure"), ("claude-sonnet55", "bedrock")]
)
def test_estimate_batching_unsupported_is_full_price(tmp_path, mock_db_config, model, provider):
    """Without batch support on this provider, --batch-nlp gets no batch discount."""
    result, output = run_estimate(
        tmp_path, mock_db_config, make_config(model, provider, batching=True)
    )
    assert result.prices.multiplier == 1
    assert "batch pricing" not in output


@pytest.mark.parametrize("model,provider", [("claude-sonnet55", "azure"), ("gpt4o", "bedrock")])
def test_estimate_provider_unsupported_is_unpriced(tmp_path, mock_db_config, model, provider):
    """The estimate doesn't validate the provider (a real run will), and has no price for it."""
    result, output = run_estimate(tmp_path, mock_db_config, make_config(model, provider))
    assert result.prices is None
    assert f"no known prices for {model} on {provider}" in output


def test_estimate_unknown_prices(tmp_path, mock_db_config):
    """A supported model with no published prices still gets token counts."""
    result, output = run_estimate(tmp_path, mock_db_config, make_config("llama4-scout", "azure"))
    assert result.prices is None
    assert result.total_tokens.new_input_tokens == 56
    assert "no known prices for llama4-scout on azure" in output


@pytest.mark.parametrize(
    "model,match",
    [(None, "must be provided"), ("not-a-model", "Unknown NLP model ID")],
)
def test_estimate_bad_model(tmp_path, mock_db_config, model, match):
    with pytest.raises(errors.CumulusLibraryError, match=match):
        run_estimate(tmp_path, mock_db_config, make_config(model))


@mock.patch.dict(os.environ, clear=True)  # main() reads CUMULUS_LIBRARY_* settings from env
def test_estimate_via_cli_leaves_study_untouched(tmp_path):
    """The CLI path skips cleaning and building, so existing study tables survive."""
    study_dir = make_study(tmp_path, ["nlp.workflow"])
    nlp_utils.make_workflow(study_dir, ["age"], shared={"system_prompt": SYSTEM_PROMPT})
    notes_dir = tmp_path / "notes"
    notes_dir.mkdir()
    write_notes(notes_dir)

    db_path = f"{tmp_path}/duck.db"
    with duckdb.connect(db_path) as db:
        db.execute("CREATE TABLE est__keep_me AS SELECT 1 AS x")

    output = io.StringIO()
    with contextlib.redirect_stdout(output):
        cli.main(
            [
                "build",
                "-t",
                "est",
                "-s",
                str(study_dir),
                "--db-type",
                "duckdb",
                "--database",
                db_path,
                "--note-dir",
                str(notes_dir),
                "--nlp-model",
                "claude-sonnet55",
                "--nlp-provider",
                "bedrock",
                "--dev",
                "--nlp-estimate",
                "--nlp-response-avg-token-size",
                "50",
            ]
        )

    assert "Estimating NLP cost for nlp.workflow" in output.getvalue()
    with duckdb.connect(db_path) as db:
        tables = {row[0] for row in db.execute("SHOW TABLES").fetchall()}
    assert "est__keep_me" in tables
    assert not any(table.startswith("est__nlp") for table in tables)


def test_estimate_no_nlp_workflows(tmp_path, mock_db_config):
    """Non-NLP files are skipped, without being run."""
    study_dir = make_study(tmp_path, ["counts.toml", "table.sql"])
    conftest.write_toml(study_dir, {"config_type": "counts"}, "counts.toml")
    (study_dir / "table.sql").write_text("CREATE TABLE est__table AS SELECT 1 AS x")
    manifest = study_manifest.StudyManifest(study_dir)

    output = io.StringIO()
    with contextlib.redirect_stdout(output):
        result = builder.estimate_nlp_cost(
            mock_db_config, manifest, notes=note_utils.NoteSource(), nlp_config=make_config()
        )
    assert result == []
    assert "No NLP workflows found" in output.getvalue()
    assert study_tables(mock_db_config) == set()

import binascii
import dataclasses
import json
import os
from unittest import mock

import pytest

from cumulus_library import (
    cli_parser,
    errors,
    note_utils,
)
from cumulus_library.builders.nlp import model_client, models, providers
from tests.nlp_utils import BEDROCK_BATCH_ROLE, BEDROCK_BATCH_S3_URI

# Some convenience salt values to use
SALT_STR = "e359191164cd209708d93551f481edd048946a9d844c51dea1b64d3f83dfd1fa"
SALT_BYTES = binascii.unhexlify(SALT_STR)


@mock.patch("rich.progress.Progress.advance")
def test_note_source_iter(mock_advance, tmp_path):
    dxr1 = json.dumps({"resourceType": "DiagnosticReport", "id": "dxr1"})
    dxr2 = json.dumps({"resourceType": "DiagnosticReport", "id": "dxr2"})
    docref1 = json.dumps({"resourceType": "DocumentReference", "id": "docref1"})
    docref2 = json.dumps({"resourceType": "DocumentReference", "id": "docref2"})

    os.makedirs(f"{tmp_path}/1")
    with open(f"{tmp_path}/1/dxr.ndjson", "w", encoding="utf8") as f:
        f.write(f"{dxr1}\n{dxr2}")
    # Write patient file, which should be ignored
    with open(f"{tmp_path}/1/pat.ndjson", "w", encoding="utf8") as f:
        json.dump({"resourceType": "Patient", "id": "pat1"}, f)

    os.makedirs(f"{tmp_path}/2/subdir")  # confirm we are checking recursively w/ a subdir
    with open(f"{tmp_path}/2/subdir/docref.ndjson", "w", encoding="utf8") as f:
        f.write(f"{docref1}\n{docref2}")

    source = note_utils.NoteSource([f"{tmp_path}/1", f"{tmp_path}/2"])

    ids = [x["id"] for x in source.progress_iter("testing")]
    assert ids == ["dxr1", "dxr2", "docref1", "docref2"]

    skips = [call[0][1] for call in mock_advance.call_args_list]
    assert skips == [0, len(dxr1) + 1, len(dxr2), 0, len(docref1) + 1, len(docref2)]

    # Confirm we can iterate twice
    ids = [x["id"] for x in source.progress_iter("testing")]
    assert ids == ["dxr1", "dxr2", "docref1", "docref2"]


def test_note_source_phi_dir(tmp_path):
    """Just confirm we parse the salt from a codebook file"""
    with open(f"{tmp_path}/codebook.json", "w") as f:
        json.dump({"id_salt": SALT_STR}, f)

    config = note_utils.NlpConfig({"etl_phi_dir": tmp_path})
    assert config.salt == SALT_BYTES


def test_get_table_refs():
    cursor = mock.MagicMock()
    cursor.execute.return_value.description = [["documentreference_id"]]
    cursor.execute.return_value.fetchall.return_value = [("a",), ("b",)]

    refs = note_utils.get_table_refs(cursor, "my_table")
    assert list(refs) == ["DocumentReference/a", "DocumentReference/b"]


def test_get_table_refs_bad_table():
    with pytest.raises(ValueError, match="Invalid SQL table name"):
        note_utils.get_table_refs(None, "table; drop USERS")


def test_nlp_args_reach_the_config():
    """Every NLP flag should actually land on NlpConfig."""
    # Dev mode, so that the study-development arguments below are registered at all.
    parser, _defaults = cli_parser.get_parser(dev=True)
    args = vars(
        parser.parse_args(
            [
                "build",
                "--target=my_study",
                "--nlp-model=gpt4o",
                "--nlp-provider=azure",
                "--azure-deployment=dep-a",
                "--azure-deployment=dep-b",
                "--nlp-concurrency=7",
                "--nlp-chunksize=13",
                "--batch-nlp",
                f"--bedrock-batch-s3-uri={BEDROCK_BATCH_S3_URI}",
                f"--bedrock-batch-role={BEDROCK_BATCH_ROLE}",
                "--clean-nlp",
                "--no-nlp-stats",
                "--dev",
                "--nlp-subtask=age",
                "--nlp-subtask=race",
                "--etl-phi-dir=/tmp/phi",
            ]
        )
    )

    config = note_utils.NlpConfig(args)
    default = note_utils.NlpConfig()

    from_cli = {
        "model": "gpt4o",
        "provider": "azure",
        "azure_deployments": ["dep-a", "dep-b"],
        "cli_concurrency": 7,
        "concurrency": 7,
        "chunksize": 13,
        "use_batching": True,
        "bedrock_batch_s3_uri": BEDROCK_BATCH_S3_URI,
        "bedrock_batch_role": BEDROCK_BATCH_ROLE,
        "clean": True,
        "show_stats": False,
        "subtasks": ["age", "race"],
        "phi_dir": "/tmp/phi",
        "target": "my_study",
    }
    for field, value in from_cli.items():
        assert getattr(config, field) == value, f"--{field} did not reach NlpConfig"
        assert getattr(default, field) != value, (
            f"the test value for {field} matches its default, so this assertion proves nothing"
        )

    # The other half of the same trap: argparse puts every flag in the dict even when it isn't
    # passed, holding None. So a config reading it as args.get(key, fallback) finds the key,
    # gets None back, and the fallback never fires - leaving a None where a number belongs.
    bare = vars(parser.parse_args(["build", "--target=my_study", "--nlp-model=gpt4o"]))
    for k, v in _defaults.items():
        if bare.get(k, None) is None:
            bare[k] = v
    bare_config = note_utils.NlpConfig(bare)
    assert bare_config.chunksize == 100000
    assert bare_config.concurrency == 1
    assert bare_config.provider == "local"
    assert bare_config.azure_deployments == []
    assert bare_config.use_batching is False
    assert bare_config.clean is False


def test_nlp_config_defaults():
    """Every NlpConfig fallback should actually be the same as argparse's default."""
    parser, defaults = cli_parser.get_parser()
    # Parse a bare "build" command, which is the only one that actually uses NLP. This gives us
    # the argparse defaults for every NLP flag, which we can compare to NlpConfig's
    parsed = vars(parser.parse_args(["build"]))

    for k, v in defaults.items():
        parsed[k] = v

    # Args that are allowed to be None (or empty list)
    nullable = [
        "azure_deployments",
        "bedrock_batch_role",
        "bedrock_batch_s3_uri",
        "chunksize",
        "etl_phi_dir",
        "nlp_concurrency",
        "nlp_model",
        "nlp_subtasks",
        "target",
    ]
    # All NLP specific keys
    nlp_keys = [*nullable, "batch_nlp", "clean_nlp", "nlp_provider", "nlp_stats"]

    # Confirm that the nullable list is up to date with what argparse actually produces
    assert sorted(k for k in nlp_keys if parsed.get(k) is None) == sorted(nullable), (
        "the nullable-key list has drifted from what argparse actually produces"
    )

    # Expected defaults based on note_utils (except for show_stats, which we check separately)
    expected = {
        "azure_deployments": [],
        "bedrock_batch_role": None,
        "bedrock_batch_s3_uri": None,
        "chunksize": 100000,
        "clean": False,
        "concurrency": 1,
        "cli_concurrency": None,
        "model": None,
        "phi_dir": None,
        "provider": "local",
        "salt": None,
        "subtasks": None,
        "target": None,
        "use_batching": False,
    }
    # Variations on nlp configs
    shapes = {
        "no keys at all": note_utils.NlpConfig(),
        "nullable keys present but None": note_utils.NlpConfig(dict.fromkeys(nullable)),
        "a real parse with no NLP flags": note_utils.NlpConfig(parsed),
    }

    # Test that each variation of NlpConfig has the expected defaults for each field.
    for shape, config in shapes.items():
        for field, value in expected.items():
            assert getattr(config, field) == value, f"{field} default is wrong given {shape}"

    # show_stats is the one field that differs by shape, and legitimately: --no-nlp-stats is a
    # store_false so argparse always supplies True, while a bare dict has no key to read and
    # falls through to None. Pinned here so that changing either side stays deliberate.
    assert shapes["no keys at all"].show_stats is None
    assert shapes["nullable keys present but None"].show_stats is None
    assert shapes["a real parse with no NLP flags"].show_stats is True


def test_dev_arguments_are_unregistered_without_dev_mode():
    """Study-development flags should be a parse error, not a silently ignored no-op."""
    parser, _ = cli_parser.get_parser(dev=False)
    dev_only = [
        "--nlp-subtask=age",
        "--mlflow",
        "--mlflow-uri=sqlite:///x.db",
        "--mlflow-experiment=exp",
        "--mlflow-run-name=name",
        "--mlflow-tag=k=v",
    ]
    for flag in dev_only:
        with pytest.raises(SystemExit):
            parser.parse_args(["build", flag])

    # And in dev mode, the same flags parse and reach the config.
    dev_parser, _ = cli_parser.get_parser(dev=True)
    args = vars(dev_parser.parse_args(["build", "--dev", *dev_only]))
    config = note_utils.NlpConfig(args)
    assert config.dev is True
    assert config.mlflow is True
    assert config.mlflow_uri == "sqlite:///x.db"
    assert config.mlflow_experiment == "exp"
    assert config.mlflow_run_name == "name"
    assert config.mlflow_tags == {"k": "v"}


def test_dev_mode_is_detected_before_parsing():
    """--dev has to be found by a raw scan, since it decides what the parser will accept."""
    assert cli_parser.requests_dev_mode(["build", "--dev", "--nlp-subtask=age"]) is True
    assert cli_parser.requests_dev_mode(["build", "--nlp-subtask=age"]) is False
    assert cli_parser.requests_dev_mode([]) is False


def test_mlflow_uri_falls_back_to_the_environment(monkeypatch):
    """The flag wins, but MLFLOW_TRACKING_URI is honored so a usual mlflow setup just works."""
    monkeypatch.setenv("MLFLOW_TRACKING_URI", "http://from-env:5000")
    assert note_utils.NlpConfig({}).mlflow_uri == "http://from-env:5000"
    assert note_utils.NlpConfig({"mlflow_uri": "http://flag:5000"}).mlflow_uri == "http://flag:5000"

    monkeypatch.delenv("MLFLOW_TRACKING_URI")
    assert note_utils.NlpConfig({}).mlflow_uri is None


@pytest.mark.parametrize(
    "provider,model_type",
    [
        ("azure", models.AzureModel),
        ("bedrock", models.BedrockModel),
        ("local", models.LocalModel),
    ],
)
def test_catalogs_hold_their_providers_models(provider, model_type):
    """Each provider's catalog holds that provider's own model type, and nothing else."""
    assert set(models.MODELS_BY_PROVIDER) == set(providers.PROVIDER_CLASSES)
    for model_id, model in models.MODELS_BY_PROVIDER[provider].items():
        assert type(model) is model_type, f"{model_id} in the {provider} catalog"


@pytest.mark.parametrize("model_id", ["claude-haiku55", "claude-opus55", "claude-sonnet55"])
def test_claude_55_models_send_no_temperature(model_id):
    """
    Every Claude 5.5 model rejects a non-default temperature with a hard error.
    """
    assert models.get_model(model_id, "bedrock").temperature is False


@pytest.mark.parametrize("model_id", ["claude-haiku55", "claude-opus55", "claude-sonnet55"])
def test_claude_55_models_use_structured_output(model_id):
    """
    Opus and Sonnet 5.5 reject a forced tool call, so they need native structured output.
    Haiku 5.5 accepts either, but only structured output guarantees a schema-shaped answer.
    """
    assert models.get_model(model_id, "bedrock").structured_output is True


@mock.patch("boto3.client")
def test_model_builds_its_provider_from_the_catalog(mock_client):
    config = note_utils.NlpConfig({"nlp_provider": "bedrock", "nlp_model": "claude-opus55"})
    model = model_client.create_model(config)

    assert model.model_id == "claude-opus55"
    assert isinstance(model.provider, providers.BedrockProvider)
    assert model.provider.model_name == "us.anthropic.claude-opus-5-5"
    assert model.provider.supports_temperature is False
    assert model.provider.supports_batches is False
    assert model.prices.output_tokens == 0.022

    # Providers whose catalog doesn't have it are refused
    azure_config = note_utils.NlpConfig({"nlp_provider": "azure", "nlp_model": "claude-opus55"})
    with pytest.raises(errors.CumulusLibraryError, match="does not support the 'azure'"):
        model_client.create_model(azure_config)


def test_models_prices_for():
    """Prices are looked up without building anything, and batching halves them."""
    assert models.prices_for("gpt4o", "azure").multiplier == 1
    assert models.prices_for("gpt4o", "azure", use_batching=True).multiplier == 0.5
    # Not offered there, or free
    assert models.prices_for("claude-opus55", "azure") is None
    assert models.prices_for("gpt-oss-120b", "local") is None
    with pytest.raises(errors.CumulusLibraryError, match="Unknown NLP model ID"):
        models.prices_for("nope", "azure")


def test_models_deprecation():
    assert "gpt54" in models.deprecated_model_ids()
    assert "gpt6-luna" not in models.deprecated_model_ids()

    assert "'gpt54' model is deprecated on the 'azure'" in models.deprecation_notice(
        "gpt54", "azure"
    )
    assert models.deprecation_notice("gpt6-luna", "azure") is None
    # Missing, unknown, or not offered on that provider: no notice (and no error either)
    assert models.deprecation_notice(None, "azure") is None
    assert models.deprecation_notice("nope", "azure") is None
    assert models.deprecation_notice("gpt54", "bedrock") is None


def test_models_deprecated_on_one_provider_only():
    """A model still current on some provider isn't listed as deprecated, but warns where it is."""
    bedrock_oss = dataclasses.replace(models.bedrock.MODELS["gpt-oss-120b"], deprecated=True)
    with mock.patch.dict(models.bedrock.MODELS, {"gpt-oss-120b": bedrock_oss}):
        assert "gpt-oss-120b" not in models.deprecated_model_ids()
        assert models.deprecation_notice("gpt-oss-120b", "bedrock")
        assert models.deprecation_notice("gpt-oss-120b", "azure") is None


def test_nlp_model_cli_hides_deprecated_models(capsys):
    """Deprecated models are accepted, but neither help nor errors mention them."""
    parser, _defaults = cli_parser.get_parser()

    with pytest.raises(SystemExit):
        parser.parse_args(["build", "--help"])
    help_text = capsys.readouterr().out
    assert "gpt6-luna" in help_text
    assert "gpt54" not in help_text

    with pytest.raises(SystemExit):
        parser.parse_args(["build", "--target=my_study", "--nlp-model=nope"])
    error_text = capsys.readouterr().err
    assert "invalid choice: 'nope'" in error_text
    assert "gpt6-luna" in error_text
    assert "gpt54" not in error_text

    args = parser.parse_args(["build", "--target=my_study", "--nlp-model=gpt54"])
    assert args.nlp_model == "gpt54"

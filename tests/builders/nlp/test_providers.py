"""
Tests for NLP models and providers (local, Azure, Bedrock): setup checks, request options, and
how each provider's responses and errors are handled.
"""

import json
from unittest import mock

import botocore.exceptions
import httpx
import openai
import pydantic
import pytest

from cumulus_library import errors, note_utils
from cumulus_library.builders.nlp import providers
from tests import nlp_utils
from tests.nlp_utils import add_dxr, read_rows


@mock.patch("openai.OpenAI")
def test_no_batching_support(mock_client, tmp_path, mock_db_config, note_source):
    workflow_path = nlp_utils.basic_workflow(tmp_path)
    model = nlp_utils.MockModel(mock_client)

    with pytest.raises(errors.CumulusLibraryError, match="does not support batching"):
        nlp_utils.run_workflow(
            workflow_path,
            mock_db_config,
            notes=note_source,
            nlp_config=model.nlp_config(batching=True),
        )


@mock.patch("openai.OpenAI")
def test_no_phi_dir(mock_client, tmp_path, mock_db_config, note_source):
    workflow_path = nlp_utils.basic_workflow(tmp_path)
    model = nlp_utils.MockModel(mock_client)
    config = model.nlp_config()
    config.phi_dir = None

    with pytest.raises(errors.CumulusLibraryError, match="Please provide a PHI dir"):
        nlp_utils.run_workflow(workflow_path, mock_db_config, notes=note_source, nlp_config=config)


@mock.patch("openai.OpenAI")
def test_bad_nlp_model(mock_client, tmp_path, mock_db_config, note_source):
    workflow_path = nlp_utils.basic_workflow(tmp_path)
    model = nlp_utils.MockModel(mock_client)
    config = model.nlp_config()

    config.model = "nope"
    with pytest.raises(errors.CumulusLibraryError, match="Unknown NLP model ID"):
        nlp_utils.run_workflow(workflow_path, mock_db_config, notes=note_source, nlp_config=config)

    config.model = None
    with pytest.raises(errors.CumulusLibraryError, match="An NLP model ID must be provided"):
        nlp_utils.run_workflow(workflow_path, mock_db_config, notes=note_source, nlp_config=config)


@mock.patch("openai.OpenAI")
def test_missing_nlp_model_but_deployment_works(mock_client, tmp_path, mock_db_config, note_source):
    # The model ID isn't in the server's model list, but the deployment fallback request
    # succeeds (the Azure workaround), so we should proceed without error.
    workflow_path = nlp_utils.basic_workflow(tmp_path)
    model = nlp_utils.MockModel(mock_client)
    model.mock_openai_model_list(models=[])

    nlp_utils.run_workflow(
        workflow_path, mock_db_config, notes=note_source, nlp_config=model.nlp_config()
    )


@mock.patch("openai.OpenAI")
def test_missing_nlp_model(mock_client, tmp_path, mock_db_config, note_source):
    # The model ID isn't in the server's model list, and the deployment fallback request also
    # fails with an APIError, so we should surface a CumulusLibraryError.
    workflow_path = nlp_utils.basic_workflow(tmp_path)
    model = nlp_utils.MockModel(mock_client)
    model.mock_openai_model_list(models=[])
    model.mock_openai_deployment_check(fail=True)

    with pytest.raises(errors.CumulusLibraryError, match="NLP server does not have model ID"):
        nlp_utils.run_workflow(
            workflow_path, mock_db_config, notes=note_source, nlp_config=model.nlp_config()
        )


@mock.patch("openai.OpenAI")
def test_bad_stop(mock_client, tmp_path, mock_db_config, note_source):
    workflow_path = nlp_utils.basic_workflow(tmp_path)
    model = nlp_utils.MockModel(mock_client)
    model.mock_openai_response({}, finish_reason="content_filter")

    builder, output = nlp_utils.run_workflow(
        workflow_path, mock_db_config, notes=note_source, nlp_config=model.nlp_config()
    )

    assert builder.stats.got_response[0] == 0
    assert "did not complete, with finish reason: content_filter" in output


@mock.patch("openai.OpenAI")
def test_cloud_model_but_local_provider(mock_client, tmp_path, mock_db_config, note_source):
    workflow_path = nlp_utils.basic_workflow(tmp_path)
    model = nlp_utils.MockModel(mock_client, model_id="gpt5")

    with pytest.raises(errors.CumulusLibraryError, match="does not support the 'local' provider"):
        nlp_utils.run_workflow(
            workflow_path, mock_db_config, notes=note_source, nlp_config=model.nlp_config()
        )


@nlp_utils.mock_env("azure")
@mock.patch("openai.AzureOpenAI")
def test_azure_happy_path(mock_client, tmp_path, mock_db_config, note_source):
    workflow_path = nlp_utils.basic_workflow(tmp_path)
    model = nlp_utils.MockModel(mock_client, provider="azure")

    builder, _ = nlp_utils.run_workflow(
        workflow_path, mock_db_config, notes=note_source, nlp_config=model.nlp_config()
    )
    assert builder.stats.got_response[0] == 1


@mock.patch("openai.AzureOpenAI")
def test_azure_bad_model(mock_client, tmp_path, mock_db_config, note_source):
    workflow_path = nlp_utils.basic_workflow(tmp_path)
    model = nlp_utils.MockModel(mock_client, model_id="claude-sonnet45", provider="azure")

    with pytest.raises(errors.CumulusLibraryError, match="does not support the 'azure' provider"):
        nlp_utils.run_workflow(
            workflow_path, mock_db_config, notes=note_source, nlp_config=model.nlp_config()
        )


@mock.patch("openai.AzureOpenAI")
def test_azure_no_env(mock_client, tmp_path, mock_db_config, note_source):
    workflow_path = nlp_utils.basic_workflow(tmp_path)
    model = nlp_utils.MockModel(mock_client, provider="azure")

    with pytest.raises(errors.CumulusLibraryError, match="Missing Azure environment variables"):
        nlp_utils.run_workflow(
            workflow_path, mock_db_config, notes=note_source, nlp_config=model.nlp_config()
        )


@nlp_utils.mock_env("azure")
@mock.patch("openai.AzureOpenAI")
def test_azure_no_schema_support(mock_client, tmp_path, mock_db_config, note_source):
    workflow_path = nlp_utils.basic_workflow(tmp_path)
    model = nlp_utils.MockModel(mock_client, provider="azure", model_id="gpt35")

    nlp_utils.run_workflow(
        workflow_path, mock_db_config, notes=note_source, nlp_config=model.nlp_config()
    )

    # Confirm that we requested just "give us json please" if model doesn't support schemas
    last_kwargs = model.openai.chat.completions.parse.call_args[1]
    assert last_kwargs["response_format"] == {"type": "json_object"}


@pytest.mark.parametrize(
    "model_id,sends_temperature",
    [
        ("gpt4o", True),
        # The reasoning models only accept their default temperature, and hard-error on ours.
        ("gpt54", False),
    ],
)
@nlp_utils.mock_env("azure")
@mock.patch("openai.AzureOpenAI")
def test_azure_temperature_support(
    mock_client, model_id, sends_temperature, tmp_path, mock_db_config, note_source
):
    """Only models that still accept a temperature should be sent one"""
    workflow_path = nlp_utils.basic_workflow(tmp_path)
    model = nlp_utils.MockModel(mock_client, provider="azure", model_id=model_id)

    builder, _ = nlp_utils.run_workflow(
        workflow_path, mock_db_config, notes=note_source, nlp_config=model.nlp_config()
    )
    assert builder.stats.got_response[0] == 1

    last_kwargs = model.openai.chat.completions.parse.call_args[1]
    assert ("temperature" in last_kwargs) is sends_temperature
    # Seed is honored everywhere, and is the only reproducibility lever left on the models that
    # dropped temperature - so it should go out with every request, whatever the model.
    assert last_kwargs["seed"] == 12345


@pytest.mark.parametrize(
    "model_id,inference_config",
    [
        ("claude-sonnet45", {"temperature": 0}),
        # Opus 4.7 and up hard-error on a temperature, and that was the only field we set,
        # so the whole inferenceConfig should be gone.
        ("claude-opus48", None),
    ],
)
@mock.patch("boto3.client")
def test_bedrock_temperature_support(
    mock_client, model_id, inference_config, tmp_path, mock_db_config, note_source
):
    """Only models that still accept a temperature should be sent one"""
    workflow_path = nlp_utils.basic_workflow(tmp_path)
    model = nlp_utils.MockModel(mock_client, provider="bedrock", model_id=model_id)

    builder, _ = nlp_utils.run_workflow(
        workflow_path, mock_db_config, notes=note_source, nlp_config=model.nlp_config()
    )
    assert builder.stats.got_response[0] == 1

    last_kwargs = model._boto.converse.call_args[1]
    assert last_kwargs.get("inferenceConfig") == inference_config
    # Dropping the temperature shouldn't have disturbed the rest of the request
    assert last_kwargs["modelId"].startswith("us.anthropic.")
    assert "toolConfig" in last_kwargs


@mock.patch("boto3.client")
def test_bedrock_happy_path(mock_client, tmp_path, mock_db_config, note_source):
    workflow_path = nlp_utils.basic_workflow(tmp_path)
    model = nlp_utils.MockModel(mock_client, provider="bedrock", model_id="claude-sonnet45")

    builder, _ = nlp_utils.run_workflow(
        workflow_path, mock_db_config, notes=note_source, nlp_config=model.nlp_config()
    )
    assert builder.stats.got_response[0] == 1


@mock.patch("boto3.client")
def test_bedrock_bad_stop(mock_client, tmp_path, mock_db_config, note_source):
    workflow_path = nlp_utils.basic_workflow(tmp_path)
    model = nlp_utils.MockModel(mock_client, provider="bedrock")
    model.mock_bedrock_response({}, stop_reason="content_filter")

    builder, output = nlp_utils.run_workflow(
        workflow_path, mock_db_config, notes=note_source, nlp_config=model.nlp_config()
    )

    assert builder.stats.got_response[0] == 0
    assert "did not complete, with stop reason: content_filter" in output


@mock.patch("boto3.client")
def test_bedrock_bad_model(mock_client, tmp_path, mock_db_config, note_source):
    workflow_path = nlp_utils.basic_workflow(tmp_path)
    model = nlp_utils.MockModel(mock_client, provider="bedrock", model_id="gpt5")

    with pytest.raises(errors.CumulusLibraryError, match="does not support the 'bedrock' provider"):
        nlp_utils.run_workflow(
            workflow_path, mock_db_config, notes=note_source, nlp_config=model.nlp_config()
        )


@mock.patch("boto3.client")
def test_bedrock_skips_wrapper_in_response(mock_client, tmp_path, mock_db_config, note_source):
    """Confirm we drop a "parameter" wrapper object in response"""
    workflow_path = nlp_utils.make_workflow(
        tmp_path, ["hello_world"], schema=nlp_utils.object_schema(hello="string")
    )

    model = nlp_utils.MockModel(mock_client, provider="bedrock")
    model.mock_bedrock_response({"parameter": {"hello": "world"}})

    nlp_utils.run_workflow(
        workflow_path, mock_db_config, notes=note_source, nlp_config=model.nlp_config()
    )

    rows = read_rows(mock_db_config, "example_nlp__nlp_hello_world_gpt_oss_120b")
    assert rows[0]["result"] == {"hello": "world"}


@pytest.mark.parametrize(
    "text",
    [
        '{"hello": 0.5}',
        '```json\n{"hello": 0.5}\n```',
        'Preamble...\n\n```json\n{"hello": 0.5}\n```\n\nSummary.',
        # No closing fence (seen from gpt-oss)
        '```json\n{"hello": 0.5}\n',
        'Here you go:\n```\n{"hello": 0.5}',
    ],
)
@mock.patch("boto3.client")
def test_bedrock_text_response(mock_client, text, tmp_path, mock_db_config, note_source):
    """Confirm we find json inside a text response"""
    workflow_path = nlp_utils.make_workflow(
        tmp_path, ["hello_world"], schema=nlp_utils.object_schema(hello="number")
    )

    model = nlp_utils.MockModel(mock_client, provider="bedrock")
    model.mock_bedrock_response(text, mode="text")

    nlp_utils.run_workflow(
        workflow_path, mock_db_config, notes=note_source, nlp_config=model.nlp_config()
    )

    rows = read_rows(mock_db_config, "example_nlp__nlp_hello_world_gpt_oss_120b")
    assert rows[0]["result"] == {"hello": 0.5}


@mock.patch("boto3.client")
def test_bedrock_no_response(mock_client, tmp_path, mock_db_config, note_source):
    workflow_path = nlp_utils.basic_workflow(tmp_path)
    model = nlp_utils.MockModel(mock_client, provider="bedrock")
    model.mock_bedrock_response("", mode="none")

    builder, output = nlp_utils.run_workflow(
        workflow_path, mock_db_config, notes=note_source, nlp_config=model.nlp_config()
    )

    assert builder.stats.got_response[0] == 0
    assert builder.stats.failed[0] == 1
    assert "Failed to process note: no response content found" in output


@mock.patch("boto3.client")
def test_bedrock_raises_exception_when_invalid_request(
    mock_client, tmp_path, mock_db_config, note_source
):
    mock_client.exceptions.ClientError = botocore.exceptions.ClientError
    mock_client.converse.side_effect = mock_client.exceptions.ClientError(
        {"Error": {"Code": 0, "Message": ""}}, ""
    )
    workflow_path = nlp_utils.basic_workflow(tmp_path)
    model = nlp_utils.MockModel(mock_client, provider="bedrock")
    model._boto.converse.side_effect = mock_client.exceptions.ClientError(
        {"Error": {"Code": 0, "Message": ""}}, ""
    )
    model._boto.exceptions.ClientError = botocore.exceptions.ClientError

    _, output = nlp_utils.run_workflow(
        workflow_path, mock_db_config, notes=note_source, nlp_config=model.nlp_config()
    )

    assert "Failed to process" in output
    # Our wrapped error, not the raw ClientError (so we know the request error handling ran)
    assert "Exception raised when handling hello world" in output


@pytest.mark.parametrize(
    "code,wrapped",
    [
        ("ValidationException", True),
        ("AccessDeniedException", True),
        # Rate limits must stay raw ClientErrors, or the dispatcher won't cool down and retry
        ("ThrottlingException", False),
        ("TooManyRequestsException", False),
    ],
)
# With structured output, only a schema rejection is retried (without the schema) - not these
@pytest.mark.parametrize("structured_output", [False, True])
@mock.patch("boto3.client")
def test_bedrock_client_errors_are_wrapped_unless_throttled(
    mock_client, structured_output, code, wrapped
):
    mock_client.return_value.exceptions.ClientError = botocore.exceptions.ClientError
    mock_client.return_value.converse.side_effect = botocore.exceptions.ClientError(
        {"Error": {"Code": code, "Message": "nope"}}, "Converse"
    )
    provider = providers.BedrockProvider("test-model", supports_structured_output=structured_output)

    class Answer(pydantic.BaseModel):
        ignored: str | None = None

    expected = errors.CumulusLibraryError if wrapped else botocore.exceptions.ClientError
    with pytest.raises(expected, match=code) as exc_info:
        provider.prompt("system", "my note", Answer)

    if wrapped:
        assert str(exc_info.value) == f"{code} Exception raised when handling my note:\n\nnope"
        assert isinstance(exc_info.value.__cause__, botocore.exceptions.ClientError)
    assert mock_client.return_value.converse.call_count == 1


@mock.patch("boto3.client")
def test_bedrock_structured_output(mock_client, tmp_path, mock_db_config, note_source):
    """Models that reject a forced tool get their schema as native structured output"""
    workflow_path = nlp_utils.make_workflow(
        tmp_path, ["hello_world"], schema=nlp_utils.object_schema(hello="number")
    )
    model = nlp_utils.MockModel(mock_client, provider="bedrock", model_id="claude-opus55")
    model.mock_bedrock_response(
        '{"hello": 0.5}', mode="text", stop_reason="end_turn", reasoning=True
    )

    nlp_utils.run_workflow(
        workflow_path, mock_db_config, notes=note_source, nlp_config=model.nlp_config()
    )

    rows = read_rows(mock_db_config, "example_nlp__nlp_hello_world_claude_opus55")
    assert rows[0]["result"] == {"hello": 0.5}

    last_kwargs = model._boto.converse.call_args[1]
    assert "toolConfig" not in last_kwargs
    text_format = last_kwargs["outputConfig"]["textFormat"]
    assert text_format["type"] == "json_schema"
    assert json.loads(text_format["structure"]["jsonSchema"]["schema"]) == {
        "additionalProperties": False,
        "properties": {"hello": {"default": None, "title": "Hello", "type": "number"}},
        "title": "test",
        "type": "object",
    }

    # Schema compilation can be slow, so we wait longer than boto's default (60s)
    timeout = providers.BedrockProvider.STRUCTURED_OUTPUT_READ_TIMEOUT
    assert mock_client.call_args[1]["config"].read_timeout == timeout
    assert timeout >= 120  # Bedrock's documented minimum


def _two_notes(tmp_path) -> note_utils.NoteSource:
    with open(f"{tmp_path}/dxr.ndjson", "w", encoding="utf8") as f:
        add_dxr("1", "hello world", f)
        add_dxr("2", "has fever", f)
    return note_utils.NoteSource([tmp_path])


@mock.patch("boto3.client")
def test_bedrock_structured_output_falls_back_for_big_schemas(
    mock_client, tmp_path, mock_db_config
):
    """A schema over Bedrock's limits is left to the prompt, with a single notice"""
    too_many_optional = {f"field_{i}": "string" for i in range(13)}
    workflow_path = nlp_utils.make_workflow(
        tmp_path, ["hello_world"], schema=nlp_utils.object_schema(**too_many_optional)
    )
    model = nlp_utils.MockModel(mock_client, provider="bedrock", model_id="claude-opus55")
    model.mock_bedrock_response("{}", mode="text", stop_reason="end_turn")

    builder, output = nlp_utils.run_workflow(
        workflow_path,
        mock_db_config,
        notes=_two_notes(tmp_path),
        nlp_config=model.nlp_config(),
    )

    assert builder.stats.got_response[0] == 2
    for call in model._boto.converse.call_args_list:
        assert "outputConfig" not in call[1]
        assert "toolConfig" not in call[1]  # these models reject a forced tool
    output = " ".join(output.split())  # undo rich's line wrapping
    assert output.count("too complex for Bedrock's structured output") == 1
    assert "an object with 13 optional properties, over the limit of 12" in output


@mock.patch("boto3.client")
def test_bedrock_structured_output_falls_back_when_rejected(mock_client, tmp_path, mock_db_config):
    """A schema Bedrock rejects is resent without it, and left to the prompt from then on"""
    workflow_path = nlp_utils.make_workflow(
        tmp_path, ["hello_world"], schema=nlp_utils.object_schema(hello="number")
    )
    model = nlp_utils.MockModel(mock_client, provider="bedrock", model_id="claude-opus55")
    model.mock_bedrock_response('{"hello": 0.5}', mode="text", stop_reason="end_turn")
    model._boto.exceptions.ClientError = botocore.exceptions.ClientError
    rejection = botocore.exceptions.ClientError(
        {"Error": {"Code": "ValidationException", "Message": "compiled grammar is too large"}},
        "Converse",
    )
    answer = model._boto.converse.return_value
    model._boto.converse.side_effect = [rejection, answer, answer]

    builder, output = nlp_utils.run_workflow(
        workflow_path,
        mock_db_config,
        notes=_two_notes(tmp_path),
        nlp_config=model.nlp_config(concurrency=1),  # so the calls come in a set order
    )

    assert builder.stats.got_response[0] == 2
    sent_schema = ["outputConfig" in call[1] for call in model._boto.converse.call_args_list]
    assert sent_schema == [True, False, False]
    output = " ".join(output.split())  # undo rich's line wrapping
    assert output.count("too complex for Bedrock's structured output") == 1
    assert "(compiled grammar is too large)" in output


@nlp_utils.mock_env("azure")
@mock.patch("openai.AzureOpenAI")
def test_openai_raises_exception_when_invalid_request(
    mock_client, tmp_path, mock_db_config, note_source
):
    exception = openai.BadRequestError(
        "",
        response=httpx.Response(
            status_code=400,
            json={
                "error": {
                    "message": "Invalid model ID or parameter",
                    "type": "invalid_request_error",
                    "param": "model",
                    "code": "invalid_model",
                }
            },
            request=httpx.Request("POST", "https://openai.com"),
        ),
        body="",
    )

    mock_client.chat.completions.parse.side_effect = exception
    workflow_path = nlp_utils.basic_workflow(tmp_path)
    model = nlp_utils.MockModel(mock_client, provider="azure")
    model.openai.chat.completions.parse.side_effect = exception

    _, output = nlp_utils.run_workflow(
        workflow_path, mock_db_config, notes=note_source, nlp_config=model.nlp_config()
    )

    assert "Failed to process" in output

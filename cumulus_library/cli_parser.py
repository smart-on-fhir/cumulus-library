"""Manages configuration for argparse"""

import argparse
import sys
import tomllib

# Plain data (it imports no provider SDKs), so the parser can list model IDs from it
from cumulus_library.builders.nlp import models

# Functions for arguments used by more than one sub-command


def _toml_open(file):
    return open(file, "rb")


class LoadFromFile(argparse.Action):
    def __call__(self, parser, namespace, values, option_string=None):
        with values as f:
            file_args = tomllib.load(f)
            for k, v in file_args.items():
                k = k.replace("-", "_")
                attribute = getattr(namespace, k, None)
                if attribute is None or attribute is False:
                    setattr(namespace, k, v)


def add_aws_config(parser: argparse.ArgumentParser) -> None:
    """Adds arguments related to aws credentials to a subparser"""
    aws = parser.add_argument_group("AWS config")
    aws.add_argument("--profile", help="AWS profile")
    aws.add_argument(
        "--workgroup",
        dest="work_group",
        help="Cumulus Athena workgroup (default: cumulus)",
    )
    aws.add_argument(
        "--region",
        help="AWS region data of Athena instance (default: us-east-1)",
    )
    aws.add_argument(
        "--s3-staging-dir",
        dest="s3_staging_dir",
        help=(
            "S3 location to write Athena query results to. "
            + "By default, the staging dir is taken from the workgroup's configuration."
        ),
    )


def add_custom_option(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "-o",
        "--option",
        action="append",
        dest="options",
        help=(
            'Add a study-specific option, as "arg:value". '
            "See individual study documentation for possible argument names"
        ),
    )


def add_data_path_argument(parser: argparse.ArgumentParser) -> None:
    """Adds path arg to a subparser"""
    parser.add_argument(
        "data_path",
        nargs="?",
        help=(
            "The path to use for exporting counts data. "
            "Can be provided via CUMULUS_LIBRARY_DATA_PATH environment variable."
        ),
    )


def add_db_config(parser: argparse.ArgumentParser, input_mode: bool = False) -> None:
    """
    Adds arguments related to database backends to a subparser

    Pass input_mode=True if the subparser is for a command that operates on input
    (e.g. a build operation) rather than output tables (e.g. a clean operation)
    """
    group = parser.add_argument_group("Database config")
    group.add_argument(
        "--db-type",
        help="Which database backend to use (default athena)",
        choices=["athena", "duckdb"],
    )
    group.add_argument(
        "--database",
        # In Athena, we use this as the schema_name (which is also called a Database
        # in their UX).
        #
        # In DuckDB, we use this as the path to the filename to store tables.
        #
        help="Database/schema name (for Athena) or file (for DuckDB)",
    )
    group.add_argument(
        "--schema_name",
        # In Athena, we use this as the schema_name.
        #
        # In DuckDB, we will eventually use this to allow for schema specification,
        # though it's in the bin of 'not implemented yet' for the way the python
        # API accesses it on connect.
        #
        help="Database/schema name (for Athena) or schema (for DuckDB)",
    )
    group.add_argument(
        "-c",
        "--max-concurrent",
        help=(
            "Specifies the upper limit of queries allowed to run in parallel. "
            "The default is database dependent, but will be 20 in most cases. "
            "If you run into memory issues with larger studies, you can dial this back."
        ),
        type=int,
    )
    if input_mode:
        group.add_argument(
            "--load-ndjson-dir",
            help="Load ndjson files from this folder",
            metavar="DIR",
        )

    # Backend-specific config:
    add_aws_config(parser)


def add_study_dir_argument(parser: argparse.ArgumentParser) -> None:
    """Adds --study-dir arg to a subparser"""
    parser.add_argument(
        "-s",
        "--study-dir",
        action="append",
        help=(
            "Optionally add one or more directories to look for study definitions in. "
            "Default is in project directory and CUMULUS_LIBRARY_STUDY_DIR, "
            "if present, followed by any supplied paths. Target, and all its "
            "subdirectories, are checked for manifests. Overriding studies with the"
            " same namespace supersede earlier ones."
        ),
    )


def add_note_dir_argument(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--note-dir",
        metavar="DIR",
        action="append",
        help=(
            "One or more directories in which to look for FHIR resources holding clinical "
            "notes (like DiagnosticReport and DocumentReference). Searched recursively. "
            "Can be an s3:// URL or local path. Only relevant for NLP workflows."
        ),
    )


def add_etl_phi_dir_argument(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--etl-phi-dir",
        metavar="DIR",
        help=(
            "The directory in which Cumulus ETL drops PHI mapping information. "
            "Can be an s3:// URL or local path. Only relevant for NLP workflows."
        ),
    )


def add_dev_argument(parser: argparse.ArgumentParser) -> None:
    """Adds the hidden --dev flag, which unlocks study-development arguments.

    This is checked before the parser is built (see cli.main), so that dev-only arguments are
    not merely hidden but genuinely unregistered on a normal run - passing one without --dev is
    an error rather than a silent no-op. Running `build --dev -h` lists them.
    """
    parser.add_argument(
        "--dev",
        action="store_true",
        help=argparse.SUPPRESS,
    )


def requests_dev_mode(cli_args: list[str] | None = None) -> bool:
    """Pre-scans the raw arguments for --dev, before argparse gets involved."""
    args = sys.argv[1:] if cli_args is None else cli_args
    if "--file" in args:
        i = args.index("--file")
        with open(args[i + 1], "rb") as f:
            arg_data = tomllib.load(f)
            if arg_data.get("dev") is True:
                return True
    return "--dev" in args


def _current_nlp_models() -> list[str]:
    deprecated = models.deprecated_model_ids()
    return [model_id for model_id in models.model_ids() if model_id not in deprecated]


def _nlp_model(value: str) -> str:
    """
    Accepts any known model, but only ever names the current (non-deprecated) ones.

    argparse's own `choices` would list every allowed value in its error message, which would
    advertise the deprecated models we're steering people away from.
    """
    if value not in models.model_ids():
        raise argparse.ArgumentTypeError(
            f"invalid choice: '{value}' (choose from {', '.join(_current_nlp_models())})"
        )
    return value


def add_nlp_config(parser: argparse.ArgumentParser, dev: bool = False) -> None:
    group = parser.add_argument_group("NLP config")
    # Getting a little fancy here so we can accept deprecated models,
    # but not advertise them in the help text.
    group.add_argument(
        "--nlp-model",
        type=_nlp_model,
        metavar=f"{{{','.join(_current_nlp_models())}}}",
        help="Which model to use for NLP (must be provided when using NLP)",
    )
    group.add_argument(
        "--nlp-provider",
        choices=["azure", "bedrock", "local"],
        help="Which model provider to use for NLP (default is local)",
    )
    group.add_argument(
        "--azure-deployment",
        action="append",
        dest="azure_deployments",
        metavar="NAME",
        help=(
            "What Azure deployment name to use for NLP (default is model name). "
            "May be passed more than once to spread requests across several deployments, "
            "which splits requests across all deployments."
        ),
    )
    group.add_argument(
        "--nlp-concurrency",
        type=int,
        dest="nlp_concurrency",
        metavar="N",
        help=(
            "How many NLP requests to keep in flight at once (default is one per deployment). "
            "Workers are spread across the deployments you provide. "
            "If the counts don't divide evenly, some deployments more workers than others. "
            "Values over 64 are allowed but print a warning. "
        ),
    )
    group.add_argument(
        "--batch-nlp",
        action="store_true",
        help="Use NLP batching mode (saves money, might take longer, not all models support it)",
    )
    group.add_argument(
        "--bedrock-batch-s3-uri",
        dest="bedrock_batch_s3_uri",
        metavar="S3_URI",
        help=(
            "S3 folder where Bedrock batch jobs stage their input and output "
            "(required for --batch-nlp with Bedrock; must be in the same region as Bedrock)"
        ),
    )
    group.add_argument(
        "--bedrock-batch-role",
        dest="bedrock_batch_role",
        metavar="ARN",
        help=(
            "IAM service role that Bedrock batch jobs use to access the --bedrock-batch-s3-uri "
            "folder (required for --batch-nlp with Bedrock)"
        ),
    )
    group.add_argument(
        "--nlp-chunksize",
        type=int,
        dest="chunksize",
        help="Number of notes to process before writing results out to storage",
    )
    group.add_argument(
        "--clean-nlp",
        action="store_true",
        help="Previous NLP task results will be deleted before uploading the new ones",
    )
    group.add_argument(
        "--no-nlp-stats",
        dest="nlp_stats",
        action="store_false",
        help="Disable printing of NLP note and token statistics",
    )
    if dev:
        add_nlp_dev_config(parser)


def add_nlp_dev_config(parser: argparse.ArgumentParser) -> None:
    """Adds NLP arguments that only make sense while developing a study.

    These are registered only in dev mode (--dev). They're for iterating on prompts and
    schemas, not for building a study you already trust.
    """
    group = parser.add_argument_group("NLP study-development config (--dev)")
    group.add_argument(
        "--nlp-subtask",
        action="append",
        dest="nlp_subtasks",
        metavar="SUBTASKS",
        help=(
            "Only build this subtask from the NLP workflow, instead of all of them. "
            "May be passed more than once to build a subset of subtasks."
        ),
    )
    group.add_argument(
        "--select-by-table",
        type=str,
        dest="select_by_table",
        help='Override workflow\'s "select_by_table" values.',
    )
    group.add_argument(
        "--nlp-estimate",
        action="store_true",
        help=(
            "Calculates a worst-case cost estimate for the study's NLP workflows. "
            "Reads and filters notes like a real run, but sends nothing to the model "
            "and writes nothing. Requires --nlp-response-avg-token-size."
        ),
    )
    group.add_argument(
        "--nlp-response-avg-token-size",
        type=int,
        metavar="TOKENS",
        help=(
            "Average output tokens per NLP response, for --nlp-estimate. Every considered note "
            "is assumed to get a response of this size."
        ),
    )
    group.add_argument(
        "--mlflow",
        action="store_true",
        help=(
            "Track this NLP run as an MLflow experiment, with one run per workflow table. "
            "Requires the optional 'mlflow' dependency: pip install 'cumulus-library[mlflow]'"
        ),
    )
    group.add_argument(
        "--mlflow-uri",
        metavar="URI",
        help=(
            "MLflow tracking server URI (default: the MLFLOW_TRACKING_URI environment "
            "variable). The connection is checked before any notes are processed."
        ),
    )
    group.add_argument(
        "--mlflow-experiment",
        metavar="NAME",
        help=("MLflow experiment to log to (default: the study name)"),
    )
    group.add_argument(
        "--mlflow-run-name",
        metavar="NAME",
        help=(
            "Base name for the MLflow runs. The table name is appended, so each table's run "
            "stays distinguishable (default: the table name, version, and model)"
        ),
    )
    group.add_argument(
        "--mlflow-tag",
        action="append",
        dest="mlflow_tags",
        metavar="KEY=VALUE",
        help="Add a tag to every MLflow run. May be passed more than once.",
    )


def add_stage_argument(parser: argparse.ArgumentParser) -> None:
    """Adds --stage arg to a subparser"""
    parser.add_argument("--stage", help="Selects which stage from the manifest to run")


def add_table_builder_argument(parser: argparse.ArgumentParser) -> None:
    """Adds --builder arg to a subparser"""
    parser.add_argument(
        "--builder",
        help=argparse.SUPPRESS,
    )


def add_target_argument(parser: argparse.ArgumentParser) -> None:
    """Adds --target arg to a subparser"""
    parser.add_argument(
        "-t",
        "--target",
        help=("Specify a study to perform actions against."),
    )


def add_verbose_argument(parser: argparse.ArgumentParser) -> None:
    """Adds --verbose arg to a subparser"""
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Prints detailed SQL query info",
    )


def add_info_argument(parser: argparse.ArgumentParser) -> None:
    """Adds --info arg to a subparser"""
    parser.add_argument(
        "-i",
        "--info",
        action="store_true",
        help=("Gets the versions of the CLI and targeted study"),
    )


def add_config_file_argument(parser: argparse.ArgumentParser) -> None:
    """Adds a --file arg to a subparser for reading in arg configs

    NOTE: always include this last, so that the cli args can override it if
    explicitly set
    """
    parser.add_argument(
        "--file",
        type=_toml_open,
        action=LoadFromFile,
        help=(
            "Reads CLI args from a toml config file. Explicit CLI args override args from a file. "
            "Make sure you target destinations if an arg has append behavior."
        ),
    )


# Parser construction


def get_parser(dev: bool = False) -> tuple[argparse.ArgumentParser, dict[str, str]]:
    """Provides parser for handling CLI arguments

    :keyword dev: whether to register the hidden study-development arguments (see --dev)
    """
    parser = argparse.ArgumentParser(
        formatter_class=argparse.RawDescriptionHelpFormatter,
        description="""Generates study tables and views from post-Cumulus ETL data.

cumulus-library will attempt to create a connection to a databse. If using 
AWS Athena, the following order of preference is used to select credentials:
  - explicit command line arguments
  - cumulus environment variables (see docs for more info)
  - Normal boto profile order (AWS env vars, ~/.aws/credentials, ~/.aws/config)""",
        epilog="See 'cumulus-library [action] -h' for usage of a specific action",
    )

    actions = parser.add_subparsers(
        title="actions",
        help="Available library actions",
        dest="action",
    )

    # Database cleaning

    clean = actions.add_parser(
        "clean", help="Removes tables & views beginning with '[target]__' from Athena"
    )

    add_stage_argument(clean)
    add_custom_option(clean)
    add_db_config(clean)
    add_target_argument(clean)
    add_study_dir_argument(clean)
    add_verbose_argument(clean)

    clean.add_argument(
        "--prefix",
        action="store_true",
        help=argparse.SUPPRESS,
    )

    clean.add_argument(
        "--skip_validation",
        action="store_true",
        help=argparse.SUPPRESS,
    )

    clean.add_argument(
        "--statistics",
        action="store_true",
        help="Remove artifacts of previous statistics runs",
        dest="stats_clean",
    )

    add_config_file_argument(clean)

    # Database building

    build = actions.add_parser(
        "build",
        help="Removes and recreates Athena tables & views for specified studies",
    )
    add_stage_argument(build)
    add_custom_option(build)
    add_data_path_argument(build)
    add_db_config(build, input_mode=True)
    add_study_dir_argument(build)
    add_note_dir_argument(build)
    add_etl_phi_dir_argument(build)
    add_nlp_config(build, dev=dev)
    add_dev_argument(build)
    add_table_builder_argument(build)
    add_target_argument(build)
    add_verbose_argument(build)
    add_info_argument(build)

    build.add_argument(
        "--continue",
        dest="continue_from",
        help=argparse.SUPPRESS,
    )
    build.add_argument(
        "--force-upload",
        action="store_true",
        help="Forces file downloads/uploads to occur, even if they already exist",
    )
    build.add_argument(
        "--prepare",
        action="store_true",
        help=argparse.SUPPRESS,
    )
    build.add_argument(
        "--statistics",
        action="store_true",
        help=(
            "Force regenerating statistics data from latest dataset. "
            "Stats are created by default when study is initially run"
        ),
        dest="stats_build",
    )
    build.add_argument(
        "--umls-key",
        help="An API Key for the UMLS API",
    )
    build.add_argument(
        "--loinc-user",
        help="A username for the LOINC API",
    )
    build.add_argument(
        "--loinc-password",
        help="An password for the LOINC API",
    )

    add_config_file_argument(build)

    # Database export

    export = actions.add_parser("export", help="Generates files on disk from Athena tables/views")
    add_stage_argument(export)
    add_custom_option(export)
    add_target_argument(export)
    add_study_dir_argument(export)
    add_data_path_argument(export)
    add_verbose_argument(export)
    add_info_argument(export)
    add_db_config(export)
    export.add_argument(
        "--archive",
        action="store_true",
        help="Generates archive of :all: study tables, ignoring manifest export list.",
    )

    add_config_file_argument(export)
    # Database import

    importer = actions.add_parser("import", help="Recreates a study from an exported archive")
    add_db_config(importer)
    add_verbose_argument(importer)
    importer.add_argument(
        "-a",
        "--archive-path",
        action="append",
        help="The path to an archive generated by the export CLI subcommand",
    )

    add_config_file_argument(importer)

    # Aggregator upload

    upload = actions.add_parser("upload", help="Bulk uploads data to Cumulus aggregator")
    add_data_path_argument(upload)
    add_info_argument(upload)
    add_target_argument(upload)

    upload.add_argument("--id", help="Site ID. Default is value of CUMULUS_AGGREGATOR_ID")
    upload.add_argument(
        "--preview",
        action="store_true",
        help="Run pre-fetch and prepare upload, but log output instead of sending.",
    )
    upload.add_argument(
        "--url",
        help=(
            "Upload URL. Default is value of CUMULUS_AGGREGATOR_URL if present, "
            "or smart cumulus instance"
        ),
    )
    upload.add_argument(
        "--network",
        help=(
            "Network name. Reach out to your aggregator administrator for the appropriate value."
        ),
    )
    upload.add_argument("--user", help="Cumulus user. Default is value of CUMULUS_AGGREGATOR_USER")

    add_config_file_argument(upload)

    # Generate a study's template-driven sql

    sql = actions.add_parser(
        "generate-sql", help="Generates a study's template-driven sql for reference"
    )
    add_custom_option(sql)
    add_db_config(sql, input_mode=True)
    add_table_builder_argument(sql)
    add_target_argument(sql)
    add_study_dir_argument(sql)

    add_config_file_argument(sql)

    # Generate markdown tables for documentation

    markdown = actions.add_parser(
        "generate-md", help="Generates markdown tables for study documentation"
    )
    add_db_config(markdown)
    add_study_dir_argument(markdown)
    add_target_argument(markdown)
    add_verbose_argument(markdown)

    add_config_file_argument(markdown)

    # Get study version

    version = actions.add_parser("version", help="Gets the versions of the CLI and studies")
    add_study_dir_argument(version)

    add_config_file_argument(version)

    defaults = {
        "profile": "default",
        "work_group": "cumulus",
        "region": "us-east-1",
        "data_path": "./",
        "db_type": "athena",
        "build_type": "default",
        "url": "https://aggregator.smartcumulus.org/",
        "nlp_provider": "local",
        "stage": "default",
    }

    return parser, defaults

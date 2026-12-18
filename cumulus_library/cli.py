#!/usr/bin/env python3
"""Utility for building/retrieving data views in AWS Athena"""

import copy
import importlib.util
import os
import pathlib
import subprocess
import sys

import cumulus_fhir_support as cfs
import requests
import rich

from cumulus_library import (
    __version__,
    base_utils,
    cli_parser,
    databases,
    enums,
    errors,
    log_utils,
    note_utils,
    study_manifest,
)
from cumulus_library.actions import (
    builder,
    cleaner,
    exporter,
    file_generator,
    importer,
    uploader,
)


class StudyRunner:
    """Class for managing cursors and invoking actions"""

    verbose = False
    schema_name = None

    def __init__(self, config: base_utils.StudyConfig, data_path: str | None):
        self.config = config
        self.data_path = data_path and pathlib.Path(data_path)

    def get_config(self, manifest: study_manifest.StudyManifest):
        schema = base_utils.get_schema(self.config, manifest)
        if schema == self.config.schema:
            return self.config
        else:
            config = copy.copy(self.config)
            config.schema = schema
            return config

    ### Creating studies

    def clean_study(
        self,
        target: str,
        study_dict: dict,
        *,
        options: dict[str, str],
        prefix: bool = False,
        skip_validation: bool = False,
    ) -> None:
        """Removes study table/views from Athena.

        While this is usually not required, since it it done as part of a build,
        this can be useful for cleaning up tables if a study prefix is changed
        for some reason.

        :param target: The study prefixes to use for IDing tables to remove
        :param study_dict: The dictionary of available study target
        :param options: The dictionary of study-specific options
        :keyword prefix: If True, does a search by string prefix in place of study name
        """
        if prefix:
            manifest = study_manifest.StudyManifest(options=options)
            cleaner.clean_study(
                config=self.get_config(manifest),
                manifest=manifest,
                prefix=target,
                skip_validation=skip_validation,
            )
        else:
            manifest = study_manifest.StudyManifest(study_dict[target], options=options)
            cleaner.clean_study(config=self.get_config(manifest), manifest=manifest)

    def clean_and_build_study(
        self,
        target: pathlib.Path,
        *,
        options: dict[str, str],
        continue_from: str | None = None,
        prepare: bool = False,
        data_path: pathlib.Path | None = None,
        notes: note_utils.NoteSource | None = None,
        nlp_config: note_utils.NlpConfig | None = None,
    ) -> None:
        """Recreates study views/tables

        :param target: A path to the study directory
        :keyword options: The dictionary of study-specific options
        :keyword continue_from: Restart a run from a specific sql file (for dev only)
        :keyword prepare: If true, will render query instead of executing
        :keyword data_path: If prepare is true, the path to write rendered data to
        :keyword notes: Source to read notes from (for NLP)
        :keyword nlp_config: NLP config options from command line
        """
        manifest = study_manifest.StudyManifest(target, self.data_path, options=options)
        try:
            if not prepare:
                builder.run_protected_table_builder(
                    config=self.get_config(manifest), manifest=manifest
                )
                # If we are dealing with subtasks, we won't know what tables to clean
                # until right before or after we run NLP, depending on the database type.
                # This means that if subtasks fail, the extant tables may end up in a bad state.
                if nlp_config and nlp_config.subtasks:
                    log_utils.log_transaction(
                        config=self.get_config(manifest),
                        manifest=manifest,
                        status=enums.LogStatuses.STARTED,
                        message=",".join(nlp_config.subtasks),
                    )
                elif not continue_from:
                    log_utils.log_transaction(
                        config=self.get_config(manifest),
                        manifest=manifest,
                        status=enums.LogStatuses.STARTED,
                    )
                    cleaner.clean_study(
                        config=self.get_config(manifest),
                        manifest=manifest,
                    )
                else:
                    log_utils.log_transaction(
                        config=self.get_config(manifest),
                        manifest=manifest,
                        status=enums.LogStatuses.RESUMED,
                    )

            builder.build_study(
                config=self.get_config(manifest),
                manifest=manifest,
                continue_from=continue_from,
                data_path=data_path,
                notes=notes,
                nlp_config=nlp_config,
                prepare=prepare,
            )
            if not prepare:
                log_utils.log_transaction(
                    config=self.get_config(manifest),
                    manifest=manifest,
                    status=enums.LogStatuses.FINISHED,
                )

        except errors.StudyManifestFilesystemError as e:
            # This should be thrown prior to any database connections, so
            # skipping logging
            raise e  # pragma: no cover
        except Exception as e:
            if not prepare:
                log_utils.log_transaction(
                    config=self.get_config(manifest),
                    manifest=manifest,
                    status=enums.LogStatuses.ERROR,
                )
            raise e

    def estimate_nlp_cost(
        self,
        target: pathlib.Path,
        *,
        options: dict[str, str],
        notes: note_utils.NoteSource,
        nlp_config: note_utils.NlpConfig,
    ) -> list:
        """
        Calculates a worst-case NLP cost estimate for a study, without building it (--nlp-estimate)

        Deliberately skips the clean and the transaction log: a dry run must not drop the study's
        tables, and has nothing to log.

        :param target: A path to the study directory
        :keyword options: The dictionary of study-specific options
        :keyword notes: Source to read notes from
        :keyword nlp_config: NLP config options from command line
        """
        manifest = study_manifest.StudyManifest(target, self.data_path, options=options)
        return builder.estimate_nlp_cost(
            config=self.get_config(manifest),
            manifest=manifest,
            notes=notes,
            nlp_config=nlp_config,
        )

    def build_matching_files(
        self,
        target: pathlib.Path,
        table_builder_name: str,
        *,
        options: dict[str, str],
        prepare: bool = False,
        data_path: pathlib.Path,
        notes: note_utils.NoteSource,
        nlp_config: note_utils.NlpConfig,
    ) -> None:
        """Runs a single table builder

        :param target: A path to the study directory
        :param table_builder_name: a builder file referenced in the study's manifest
        :keyword options: The dictionary of study-specific options
        :keyword prepare: If true, will render query instead of executing
        :keyword data_path: If prepare is true, the path to write rendered data to
        :keyword notes: Source to read notes from (for NLP)
        :keyword nlp_config: NLP config options from command line
        """
        manifest = study_manifest.StudyManifest(target, options=options)
        # In case someone is using the --builder command with a study that hasn't been run,
        # we'll make sure the protected tables are available.
        builder.run_protected_table_builder(config=self.get_config(manifest), manifest=manifest)
        builder.build_matching_files(
            config=self.get_config(manifest),
            manifest=manifest,
            builder=table_builder_name,
            prepare=prepare,
            data_path=data_path,
            notes=notes,
            nlp_config=nlp_config,
        )

    ### Data exporters
    def export_study(
        self,
        target: pathlib.Path,
        data_path: cfs.FsPath,
        archive: bool,
        *,
        options: dict[str, str],
    ) -> None:
        """Exports aggregates defined in a manifest

        :param target: A path to the study directory
        :param data_path: The location to export data to
        :param archive: If true, will export all tables, otherwise uses manifest list
        :param options: The dictionary of study-specific options
        """
        manifest = study_manifest.StudyManifest(target, str(data_path), options=options)
        exporter.export_study(
            config=self.get_config(manifest),
            manifest=manifest,
            data_path=data_path,
            archive=archive,
        )

    def generate_study_sql(
        self,
        target: pathlib.Path,
        *,
        options: dict[str, str],
    ) -> None:
        """Materializes study sql from templates

        :param target: A path to the study directory
        :param options: The dictionary of study-specific options
        """
        manifest = study_manifest.StudyManifest(target, options=options)
        file_generator.run_generate_sql(config=self.get_config(manifest), manifest=manifest)

    def generate_study_markdown(
        self,
        target: pathlib.Path,
    ) -> None:
        """Materializes study sql from templates

        :param target: A path to the study directory
        """
        manifest = study_manifest.StudyManifest(target)
        file_generator.run_generate_markdown(config=self.get_config(manifest), manifest=manifest)


def get_abs_path(path: str) -> pathlib.Path:
    """Convenience method for handling abs vs rel paths"""
    if path[0] == "/":
        return pathlib.Path(path)
    else:
        return pathlib.Path(pathlib.Path.cwd(), path)


def get_study_dict(alt_dir_paths: list) -> dict[str, pathlib.Path] | None:
    """Gets valid study target from ./studies/, and any pip installed studies

    :returns: A list of Path objects
    """
    manifest_studies = {}
    cli_path = pathlib.Path(__file__).resolve().parents[0]

    # first, we'll take note of our own internal studies
    paths = [pathlib.Path(cli_path, "studies")]

    # then, we'll get any installed public studies
    study_allowlist = base_utils.get_study_allowlist()
    for module_name in filter(None, study_allowlist.values()):
        if spec := importlib.util.find_spec(module_name):
            paths += [pathlib.Path(x) for x in spec.submodule_search_locations]

    # lastly, any user supplied paths. These take precedence.
    if alt_dir_paths is not None:
        paths = paths + alt_dir_paths

    # Now actually search all the paths for manifest.toml files
    for path in paths:
        found_studies = get_studies_by_manifest_path(path)
        manifest_studies.update(found_studies)
    return manifest_studies


def get_studies_by_manifest_path(path: pathlib.Path) -> dict[str, pathlib.Path]:
    """Recursively search for manifest.toml files from a given path"""
    manifest_paths = {}
    for child_path in path.iterdir():
        if child_path.is_dir():
            manifest_paths.update(get_studies_by_manifest_path(child_path))
        elif child_path.name == "manifest.toml":
            try:
                # Pass empty options, since we are not in a study-specific context
                manifest = study_manifest.StudyManifest(path, options={})
                manifest_paths[manifest.get_study_prefix()] = path
            except errors.StudyManifestParsingError as exc:
                rich.print(f"[bold red] Ignoring study in '{path}': {exc}")
    return manifest_paths


def run_cli(args: dict):
    """Controls which library tasks are run based on CLI arguments"""
    console = rich.get_console()
    if args["action"] != "import" and not args.get("target"):
        sys.exit("Please specify a study with `-t [study_name]`.")
    if args["action"] == "upload":
        try:
            uploader.upload_files(args)
        except requests.RequestException as e:  # pragma: no cover
            rich.print(str(e))
            sys.exit()
    elif args["action"] == "install":
        allowlist = base_utils.get_study_allowlist()
        target = args["target"]
        if target not in allowlist.keys():
            sys.exit(
                f"{args['target']} is not an official cumulus library study.\n"
                f"Available studies: {', '.join(allowlist.keys())}"
            )
        if allowlist[target] is None:
            rich.print(f"{target} is installed with cumulus-library.")
        else:
            subprocess_args = [sys.executable, "-m", "pip", "install", allowlist[target]]
            if args["path"]:
                subprocess_args = [*subprocess_args, "--target", args["path"]]
            subprocess.check_call(subprocess_args)  # noqa: S603

    # all other actions require connecting to the database
    else:
        # if we're targeting a builder explicitly, we always want to
        # run in drop mode
        if builder := args.get("builder"):
            drop_table = builder
        else:
            drop_table = args.get("drop_table")
        db, schema = databases.create_db_backend(args)
        config = base_utils.StudyConfig(
            db=db,
            schema=schema,
            drop_table=drop_table,
            force_upload=args.get("force_upload", False),
            verbose=args.get("verbose"),
            umls_key=args.get("umls_key"),
            loinc_user=args.get("loinc_user"),
            loinc_password=args.get("loinc_password"),
            options=args.get("options"),
            stage=args.get("stage"),
        )
        try:
            runner = StudyRunner(config, data_path=args.get("data_path"))
            if not args.get("prepare"):
                console.print("[italic] Connecting to database...")
                runner.config.db.cursor().execute("SHOW DATABASES")
            study_dict = get_study_dict(args.get("study_dir"))
            if "prefix" not in args.keys():
                if target := args.get("target"):
                    if target not in study_dict:
                        sys.exit(
                            f"{target} was not found in available studies: "
                            f"{list(study_dict.keys())}.\n\n"
                            "If you are trying to run a custom study, make sure "
                            "you include `-s path/to/study/dir` as an argument."
                        )
            if args["action"] == "clean":
                runner.clean_study(
                    target=args["target"],
                    study_dict=study_dict,
                    prefix=args["prefix"],
                    skip_validation=args["skip_validation"],
                    options=args["options"],
                )
            elif args["action"] == "build":
                notes = note_utils.NoteSource(args["note_dir"])
                nlp_config = note_utils.NlpConfig(args)

                if nlp_config.estimate:
                    runner.estimate_nlp_cost(
                        study_dict[target],
                        options=args["options"],
                        notes=notes,
                        nlp_config=nlp_config,
                    )
                elif args["builder"]:
                    runner.build_matching_files(
                        study_dict[args["target"]],
                        args["builder"],
                        options=args["options"],
                        prepare=args["prepare"],
                        data_path=args["data_path"],
                        notes=notes,
                        nlp_config=nlp_config,
                    )
                else:
                    runner.clean_and_build_study(
                        study_dict[target],
                        continue_from=args["continue_from"],
                        options=args["options"],
                        prepare=args["prepare"],
                        data_path=args["data_path"],
                        notes=notes,
                        nlp_config=nlp_config,
                    )

            elif args["action"] == "export":
                if args["archive"]:
                    warning_text = (
                        "🚨[bold red] This will export all study tables [/bold red]🚨"
                        "\n\nDepending on your study definition, this data may contain "
                        "data that would be characterized as a [italic]limited data "
                        "set[/italic], primarily dates, on a per patient level.\n\n"
                        "[bold]By doing this, you are assuming the responsibility for "
                        "meeting your organization's security requirements for "
                        "storing this data in a secure manner.[/bold]\n\n"
                        "Type Y to proceed, or any other value to quit.\n"
                    )
                    console.print(warning_text)
                    response = input()
                    if response.lower() != "y":
                        sys.exit()
                runner.export_study(
                    study_dict[args["target"]],
                    cfs.FsPath(args["data_path"]),
                    args["archive"],
                    options=args["options"],
                )

            elif args["action"] == "import":
                for archive in args["archive_path"]:
                    archive = get_abs_path(archive)
                    importer.import_archive(config, archive_path=archive)

            elif args["action"] == "generate-sql":
                runner.generate_study_sql(study_dict[args["target"]], options=args["options"])

            elif args["action"] == "generate-md":
                runner.generate_study_markdown(study_dict[args["target"]])
        finally:
            config.db.close()
        # For unit testing only
        return config


def _get_args(args):
    """Entrypoint for getting parsed args after env var lookup

    Intended for unit tests only"""
    pass


def report_version_info(args, console: rich.console.Console, filter_by_target: bool = False):
    table = rich.table.Table(title=f"cumulus-library version: {__version__}")
    table.add_column("Study Name", style="green")
    table.add_column("Version", style="blue")
    studies = get_study_dict(args.get("study_dir"))

    sorted_studies = sorted(studies.keys())
    if filter_by_target:
        sorted_studies = sorted(keys for keys in studies.keys() if args.get("target") in keys)

    for study in sorted_studies:
        try:
            spec = importlib.util.spec_from_file_location(
                "study_init", studies[study] / "__init__.py"
            )
            study_init = importlib.util.module_from_spec(spec)
            sys.modules["study_init"] = study_init
            spec.loader.exec_module(study_init)
            table.add_row(study, study_init.__version__)
        except Exception:
            table.add_row(study, "No version defined")
    console.print(table)


def main(cli_args=None):
    """Reads CLI input/environment variables and invokes library calls"""

    # Dev mode has to be resolved before the parser exists, since it decides which arguments
    # the parser will accept at all.
    parser, defaults = cli_parser.get_parser(dev=cli_parser.requests_dev_mode(cli_args))
    args = vars(parser.parse_args(cli_args))
    console = rich.get_console()
    arg_env_pairs = (
        ("data_path", "CUMULUS_LIBRARY_DATA_PATH"),
        ("db_type", "CUMULUS_LIBRARY_DB_TYPE"),
        ("id", "CUMULUS_AGGREGATOR_ID"),
        ("load_ndjson_dir", "CUMULUS_LIBRARY_LOAD_NDJSON_DIR"),
        ("profile", "CUMULUS_LIBRARY_PROFILE"),
        ("region", "CUMULUS_LIBRARY_REGION"),
        ("schema_name", "CUMULUS_LIBRARY_SCHEMA_NAME"),
        ("database", "CUMULUS_LIBRARY_DATABASE"),
        ("max_concurrent", "CUMULUS_LIBRARY_MAX_CONCURRENT"),
        ("note_dir", "CUMULUS_LIBRARY_NOTE_DIR"),
        ("study_dir", "CUMULUS_LIBRARY_STUDY_DIR"),
        ("umls_key", "UMLS_API_KEY"),
        ("loinc_user", "LOINC_USER"),
        ("loinc_password", "LOINC_PASSWORD"),
        ("url", "CUMULUS_AGGREGATOR_URL"),
        ("user", "CUMULUS_AGGREGATOR_USER"),
        ("network", "CUMULUS_AGGREGATOR_NETWORK"),
        ("work_group", "CUMULUS_LIBRARY_WORKGROUP"),
        ("s3_staging_dir", "CUMULUS_S3_STAGING_DIR"),
    )
    read_env_vars = []
    # Check if the arg is not supplied, or if the var is using the default value
    # of the action selected on the CLI
    for pair in arg_env_pairs:
        if args.get(pair[0]) is None:
            if env_val := os.environ.get(pair[1]):
                if pair[0] in {"note_dir", "study_dir"}:
                    args[pair[0]] = [env_val]
                else:
                    args[pair[0]] = env_val
                read_env_vars.append([pair[1], env_val])
    for key, val in defaults.items():
        if key in args and args[key] is None:
            args[key] = val
    _get_args(args)
    # We process this arg first, since version checking uses it
    if args.get("study_dir"):
        posix_paths = []
        for path in args["study_dir"]:
            posix_paths.append(get_abs_path(path))
        args["study_dir"] = posix_paths
    if args["action"] is None:
        sys.exit("No actions selected. Run 'cumulus-library -h' for details about actions.")

    if args.get("target") and args["target"].lower() == "cohorts":
        exit_msg = "'cohorts' is a reserved study name. Please choose a different target."
        if args["action"] == "clean":
            exit_msg += (
                "\nIf you want to remove all manually created cohorts, you can use the args "
                "'--prefix --target cohorts__' to delete these tables. Note that there is "
                "no way to undo this action."
            )
        sys.exit(exit_msg)

    if args["action"] == "version":
        report_version_info(args, console)
        sys.exit(0)

    if args.get("info"):
        report_version_info(args, console, True)

    if args.get("select_by_table") is not None and args.get("nlp_subtasks") is None:
        sys.exit("--select-by-table can only be used together with --nlp-subtask.")

    response_size = args.get("nlp_response_avg_token_size")
    if args.get("nlp_estimate"):
        if response_size is None:
            sys.exit("--nlp-estimate requires --nlp-response-avg-token-size.")
        if response_size <= 0:
            sys.exit("--nlp-response-avg-token-size must be a non-zero positive number of tokens.")
        # The estimate always covers every NLP workflow in the stage, and never builds or
        # renders anything, so these would otherwise be silently ignored.
        for key, flag in (
            ("builder", "--builder"),
            ("continue_from", "--continue"),
            ("prepare", "--prepare"),
        ):
            if args.get(key):
                sys.exit(f"--nlp-estimate cannot be used together with {flag}.")
    elif response_size is not None:
        sys.exit("--nlp-response-avg-token-size can only be used together with --nlp-estimate.")

    if len(read_env_vars) > 0:
        table = rich.table.Table(title="Values read from environment variables")
        table.add_column("Environment Variable", style="green")
        table.add_column("Value", style="cyan")
        for row in read_env_vars:
            if row[0] in ["CUMULUS_AGGREGATOR_ID", "LOINC_PASSWORD", "UMLS_API_KEY"]:
                table.add_row(row[0], "#########")  # pragma: no cover
            else:
                table.add_row(row[0], row[1])

        console.print(table)

    options = {}
    cli_options = args.get("options") or []
    for c_arg in cli_options:
        c_arg = c_arg.split(":", 1)
        if len(c_arg) == 1:
            sys.exit(
                f"Custom argument '{c_arg}' is not validly formatted.\n"
                "Custom arguments should be of the form 'argname:value'."
            )
        options[c_arg[0]] = c_arg[1]
    args["options"] = options

    if args.get("profile") and args["profile"] != "default":
        os.environ["AWS_PROFILE"] = args["profile"]
    cfs.FsPath.register_options(region=args.get("region"))

    if args.get("data_path"):
        data_path_as_cfs = cfs.FsPath(args["data_path"])
        if not data_path_as_cfs.is_local:
            if args["action"] == "build":
                default_data_path = defaults["data_path"]
                rich.print(
                    "WARNING: An S3 location was specified for build "
                    f"which does not support S3 paths. Defaulting to {default_data_path}"
                )
                args["data_path"] = default_data_path
        else:
            # don't need absolute path for S3 paths
            args["data_path"] = get_abs_path(args["data_path"])

    return run_cli(args)


def main_cli():  # called by the generated wrapper scripts
    main()  # pragma: no cover


if __name__ == "__main__":
    main()  # pragma: no cover

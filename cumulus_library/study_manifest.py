"""Class for loading study configuration data from manifest.toml files"""

import copy
import csv
import dataclasses
import json
import pathlib
import re
import shutil
import subprocess
import sys
import tomllib

import msgspec

from cumulus_library import enums, errors
from cumulus_library.builders import counts_utils

DASHBOARD_TYPES = [
    "string",
    "integer",
    "float",
    "boolean",
    "day",
    "week",
    "month",
    "year",
]

VALID_SUFFIXES = [".sql", ".toml", ".workflow", ".py"]

DATA_DICT_CSV_COLS = ["name", "table", "display", "description", "details", "type"]


@dataclasses.dataclass(kw_only=True)
class ManifestExport:
    name: str
    export_type: str
    description: str | None = None


# These msgspec Structs define the expected formats for manifests & submanifests


class DataDictionaryItemOverride(msgspec.Struct, forbid_unknown_fields=True, omit_defaults=True):
    display: str | None = None
    description: str | None = None
    details: str | None = None
    type: str | None = None


class DataDictionaryItem(msgspec.Struct, forbid_unknown_fields=True, omit_defaults=True):
    display: str | None = None
    description: str | None = None
    details: str | None = None
    type: str | None = None
    overrides: dict[str, DataDictionaryItemOverride] | None = None


class DataDictionary(msgspec.Struct, forbid_unknown_fields=True, omit_defaults=True):
    fields: dict[str, DataDictionaryItem] | None = None


class ManifestExportTable(msgspec.Struct, forbid_unknown_fields=True, omit_defaults=True):
    name: str
    description: str | None = None


class ManifestAction(msgspec.Struct, forbid_unknown_fields=True, omit_defaults=True):
    type: str | None = None
    description: str | None = None  # deprecated
    label: str | None = None
    files: list[str] | None = None
    tables: list[str | ManifestExportTable] | None = None
    skip_by_default: bool | None = False


class ManifestAdvancedOptions(msgspec.Struct, forbid_unknown_fields=True, omit_defaults=True):
    dedicated_schema: str | None = None
    dynamic_study_prefix: str | None = None


class ManifestConfig(msgspec.Struct, forbid_unknown_fields=True, omit_defaults=True):
    study_prefix: str | None = None
    description: str | None = None
    data_dictionary: str | DataDictionary | None = None
    stages: dict[str, list[ManifestAction]] | None = None
    advanced_options: ManifestAdvancedOptions | None = None
    subject_grain_column: str | None = None
    subject_grain_tables: list[str] | None = None


class SubmanifestConfig(msgspec.Struct, forbid_unknown_fields=True, omit_defaults=True):
    actions: list[ManifestAction]


class StudyManifest:
    """Handles interactions with study directories and manifest files"""

    PREFIX_REGEX = re.compile(r"[a-zA-Z][a-zA-Z0-9_]*")
    VALID_ACTIONS = ("serial", "parallel", "submanifest")

    def __init__(
        self,
        study_path: pathlib.Path | str | None = None,
        data_path: pathlib.Path | str | None = None,
        *,
        options: dict[str, str] | None = None,
    ):
        """Instantiates a StudyManifest.

        Note: while you can supply a custom path to load an arbitrary toml file, only a file
        named 'manifest.toml' will be detected automatically. Other filenames can be used
        for experimentation, or for rendering out artifacts that can then be packaged as part
        of a study for distribution.

        :param study_path: A Path object pointing to the directory, or a toml path, optional
        :param data_path: A Path object pointing to the dir to save/load ancillary files from,
            optional
        :param options: Command line study-specific options for dynamic manifest values, optional
        """
        self._study_prefix = None
        self._study_path = None
        self.data_path = None
        self._study_config = {}
        self._has_stats = False
        self.subject_grain_ref = None
        self.subject_grain_tables = []
        if study_path is not None:
            self._load_study_manifest(pathlib.Path(study_path), options or {})
        if data_path is not None:
            self.data_path = pathlib.Path(data_path)

    def __repr__(self):  # pragma: no cover
        return str(self._study_config)

    def _read_toml(self, path, doc_type) -> dict:
        """Runs a toml file through a format checker and returns a python dict"""
        try:
            with open(path, "rb") as file:
                file_bytes = file.read()
                return msgspec.to_builtins(msgspec.toml.decode(file_bytes, type=doc_type))
        except FileNotFoundError as e:
            raise errors.StudyManifestFilesystemError(
                f"Missing or invalid manifest found at {path}"
            ) from e
        except (msgspec.ValidationError, msgspec.DecodeError) as e:
            raise errors.StudyManifestParsingError(
                f"Manifest formatting error at path {path}: {e!s}. \n"
                "You may be using an different version of a study manifest. See "
                "https://docs.smarthealthit.org/cumulus/library/study-configuration.html "
                "for more information about what fields are expected in a manifest."
            )

    def _validate_action(self, action: dict, source: pathlib.Path):
        action_type = action.get("type")
        if action_type is not None and action_type not in [e.value for e in enums.ManifestActions]:
            raise errors.StudyManifestParsingError(
                f"Action type '{action_type}' in {source} is not a valid action.\n"
                f"Valid action types: {', '.join(enums.ManifestActions)}."
            )
        if action_type is None or action_type.startswith("build:"):
            if action.get("files") is None:
                raise errors.StudyManifestParsingError(
                    f"The following action in {source} is missing an expected key, 'files':\n"
                    f"{action}"
                )
        elif action_type.startswith("export:"):
            if action.get("tables") is None:
                raise errors.StudyManifestParsingError(
                    f"The following action in {source} is missing an expected key, 'tables':\n"
                    f"{action}"
                )
        if any(x in action.get("label", "") for x in ["[", "]"]):
            raise errors.StudyManifestParsingError(
                "The following label contains square brackets, which are reserved characters:\n"
                f"{action['label']}\n"
                "Please update the label to remove these brackets."
            )

    def _has_stats_workflows(self) -> bool:
        for stage in self._study_config.get("stages", {}).values():
            for action in stage:
                for file in action.get("files", []):
                    if file.endswith(".toml") or file.endswith(".workflow"):
                        with open(self._study_path / file, "rb") as f:
                            workflow_conf = tomllib.load(f)
                            if workflow_conf["config_type"] in [
                                x.value for x in enums.StatisticsTypes
                            ]:
                                return True
        return False

    def _format_action(self, action):
        """Handles optional param coercion for actions"""
        if action.get("type") is None:
            action["type"] = "build:serial"
        elif action["type"].startswith("export"):
            formatted_tables = []
            if tables := action.get("tables"):
                for table in tables:
                    if (
                        isinstance(table, str)
                        and not table.endswith(".toml")
                        and not table.endswith(".workflow")
                    ):
                        formatted_tables.append({"name": table})
                    else:
                        formatted_tables.append(table)
            action["tables"] = formatted_tables
        if action.get("label") is None and action.get("description") is not None:
            action["label"] = action["description"]
        return action

    def _parse_data_dictionary_csv(self, file_buf) -> dict:
        reader = csv.reader(file_buf)
        headers = next(reader)
        for header in headers:
            if header not in DATA_DICT_CSV_COLS:
                raise errors.StudyManifestParsingError(
                    f"Data dictionary column {header} is invalid:\n"
                    f"Allowed headers {', '.join(c for c in DATA_DICT_CSV_COLS)}"
                )
        if "name" not in headers:
            raise errors.StudyManifestParsingError(
                "Data dictionary is missing required column 'name'."
            )

        data_dict = {}
        # We're going to construct a dictionary structure from each csv row.
        # We can't assume anything about the ordering in the csv, so we're going
        # to be a little bit careful about how we handle construction, making sure
        # we get items and append overrides/base columns as we go rather than just
        # overwriting things
        for row in reader:
            if len(headers) != len(row):
                raise errors.StudyManifestParsingError(
                    "Data dictionary row length does not match headers:\n"
                    f"Headers{headers}\n"
                    f"Row: {row}"
                )
            name = ""
            override = ""
            record = {}
            for pos in range(0, len(headers)):
                header = headers[pos]
                if header == "table":
                    override = row[pos]
                elif header == "name":
                    name = row[pos]
                    if name == "":
                        raise errors.StudyManifestParsingError(
                            "Data dictionary row does not have an entry for name:\n"
                            f"{headers}\n"
                            f"{row}"
                        )
                else:
                    if row[pos] != "":
                        record[header] = row[pos]
            # create the base definition, assuming that an override may already exit
            if override == "":
                column_desc = data_dict.get(name, {})
                for k, v in record.items():
                    column_desc[k] = v
                data_dict[name] = column_desc
            # otherwise, if we've got an override, create the base if it doesn't exist
            # and just drop the override in
            else:
                overrides = data_dict.setdefault(name, {}).setdefault("overrides", {})
                overrides[override] = record
        return {"fields": data_dict}

    def _load_data_dictionary(self):
        if self._study_config.get("data_dictionary") is None:
            return
        dict_file = self._study_config["data_dictionary"]
        try:
            with open(self._study_path / dict_file) as file_buf:
                if dict_file.endswith(".csv"):
                    data_dict = self._parse_data_dictionary_csv(file_buf)
                    # we'll round trip this through json to get it through msgspec validation
                    data_dict = msgspec.json.encode(data_dict)
                    data_dict = msgspec.json.decode(data_dict, type=DataDictionary)
                elif dict_file.endswith(".json"):
                    file = file_buf.read()
                    data_dict = msgspec.json.decode(file, type=DataDictionary)
                elif dict_file.endswith(".toml"):
                    file = file_buf.read()
                    data_dict = msgspec.toml.decode(file, type=DataDictionary)
                else:
                    raise errors.StudyManifestParsingError(
                        f"{dict_file} is not a supported format. Expected formats: csv,json,toml"
                    )
        except msgspec.ValidationError as e:
            raise errors.StudyManifestParsingError(
                f"Found unexpected field '{str(e).split('`')[1]}' in {dict_file}."
            )
        self._study_config["data_dictionary"] = json.loads(msgspec.json.encode(data_dict.fields))
        for name, config in self._study_config["data_dictionary"].items():
            type_defs = []
            if "type" in config.keys():
                type_defs.append(config["type"])
            if "overrides" in config.keys():
                for sub_v in config["overrides"].values():
                    if "type" in sub_v.keys():
                        type_defs.append(sub_v["type"])

            for type_def in type_defs:
                if type_def not in DASHBOARD_TYPES:
                    raise errors.StudyManifestParsingError(
                        f"Found unexpected type '{type_def}' for column {name}"
                    )

    ### toml parsing helper functions
    def _load_study_manifest(self, study_path: pathlib.Path, options: dict[str, str]) -> None:
        """Reads in a config object from a directory containing a manifest.toml

        :param study_path: A pathlib.Path object pointing to a study directory or a toml file
        :param options: Command line study-specific options (--option=A:B)
        :raises StudyManifestParsingError: the manifest.toml is malformed or missing.
        """
        if study_path.is_dir():
            study_path = study_path / "manifest.toml"
        elif not study_path.name.endswith(".toml"):  # pragma: no cover
            raise errors.CumulusLibraryError(f"{study_path} is not a valid toml file")
        config = self._read_toml(study_path, ManifestConfig)
        defined_stages = list(config.get("stages", {}).keys())
        if len(defined_stages) == 0:
            raise errors.StudyManifestParsingError(
                f"{study_path} does not contain any stage definitions.\n"
                "See https://docs.smarthealthit.org/cumulus/library/study-configuration.html "
                "for more details about creating manifests."
            )

        # If we're importing from submanifest, we'll do an inline swap out of the submanifest for
        # the actions defined in the submanifest.
        # This means we can assume everywhere else that we don't need to worry about submanifests.
        all_actions = []
        for stage in defined_stages:
            if stage == "all":
                raise errors.StudyManifestParsingError(
                    "'all' is a reserved word for stage name. Please select a different name."
                )
            actions = []
            for action in config["stages"][stage]:
                if action.get("type") == "submanifest":
                    for submanifest in action.get("files", []):
                        subconfig = self._read_toml(
                            study_path.parent / submanifest, SubmanifestConfig
                        )
                        for subaction in subconfig.get("actions"):
                            actions.append(self._format_action(subaction))
                            self._validate_action(subaction, study_path.parent / submanifest)
                            all_actions.append(subaction)
                else:
                    actions.append(self._format_action(action))
                    self._validate_action(action, study_path)
                    all_actions.append(action)

            config["stages"][stage] = actions

        config["stages"]["all"] = [x for x in all_actions if not x.get("skip_by_default")]

        # We'll set these to class vars now so we can reuse the class getters
        # to finish setup and validation
        self._study_config = config
        self._study_path = study_path.parent

        # We'll get the file list once to check for invalid file refs
        self.get_file_list(stage)

        if dynamic_study_prefix := config.get("advanced_options", {}).get("dynamic_study_prefix"):
            self._study_prefix = self._run_dynamic_script(dynamic_study_prefix, options)
        elif config.get("study_prefix") and isinstance(config["study_prefix"], str):
            self._study_prefix = config["study_prefix"]

        if not self._study_prefix or not re.fullmatch(self.PREFIX_REGEX, self._study_prefix):
            raise errors.StudyManifestParsingError(f"Invalid prefix in manifest at {study_path}")
        self._study_prefix = self._study_prefix.lower()

        # Finally, let's see if we're using a sampling workflow or have a data dictionary

        self._has_stats = self._has_stats_workflows()
        self._load_data_dictionary()

    def get_study_prefix(self) -> str | None:
        """Reads the name of a study prefix from the in-memory study config

        :returns: A string of the prefix in the manifest, or None if not found
        """
        return self._study_prefix

    def get_formatted_study_prefix(self) -> str | None:
        """Returns the appropriately formatted value for a study prefix"""
        if dedicated := self._study_config.get("advanced_options", {}).get("dedicated_schema"):
            return f"{dedicated}."
        return f"{self._study_prefix}__"

    def get_dedicated_schema(self) -> str | None:
        """Reads the contents of the dedicated schema in the options dict

        :returns: A dictionary of objects, or None if not found
        """
        options = self._study_config.get("advanced_options", {})
        return options.get("dedicated_schema")

    def get_data_dictionary(self) -> dict | None:
        """Reads the contents of the data dictionary in the manifest

        :returns: A list of dictionaries, or None if not found
        """
        fields = self._study_config.get("data_dictionary", None)
        if fields is None:
            return None
        return fields

    def get_stages(self) -> list:
        """Returns the names of all stages defined in the manifest"""
        return list(self._study_config.get("stages", {}).keys())

    def get_stage(self, stage) -> list:
        """Returns the contents of the specified stage"""
        stage_contents = self._study_config.get("stages", {}).get(stage, [])
        # if we're looking for a default stage and we don't find it, assume we should run everything
        if stage == "default" and stage_contents == []:
            stage_contents = self._study_config.get("stages", {}).get("all", [])
        return stage_contents

    def get_file_list(
        self,
        stage_name: str = "default",
        continue_from: str | None = None,
    ) -> list[str | dict] | None:
        """Reads the contents of the file_config array or dict from the manifest
        :param stage_name: the stage_name to get the files of ('default' if not specified)
        :continue_from: a specific file to pick up a build from.
        :returns: An array of files from the manifest
        :raises StudyManifestParsingError: If the file in continue_from does not exist
        """
        files_or_dirs = []
        found_continue_point = False

        stage = self.get_stage(stage_name)
        for action in stage:
            if not action.get("type", "").startswith("build:"):
                continue
            if continue_from and not found_continue_point:
                for index, file in enumerate(action["files"]):
                    if continue_from in file:
                        found_continue_point = True
                        if action.get("type") == enums.ManifestActions.PARALLEL.value:
                            files_or_dirs = files_or_dirs + action["files"]
                        else:
                            files_or_dirs = files_or_dirs + action["files"][index:]

                        break
            else:
                files_or_dirs = files_or_dirs + action["files"]
        if continue_from and not found_continue_point:
            raise errors.StudyManifestParsingError(f"No files matching '{continue_from}' found")
        files = []
        root_path = self._study_path
        for item in files_or_dirs:
            found_files = []
            try:
                if not any([item.endswith(x) for x in VALID_SUFFIXES]):
                    for path in (root_path / f"{item}/").rglob("*"):
                        if path.suffix in VALID_SUFFIXES and path.name != "manifest.toml":
                            found_files.append(str(path).replace(f"{self._study_path!s}/", ""))
                    if len(found_files) == 0:
                        raise errors.StudyManifestParsingError
                    else:
                        files = files + found_files
                else:
                    if (root_path / item).exists():
                        files.append(item)
                    else:
                        raise errors.StudyManifestParsingError
            except errors.StudyManifestParsingError:
                raise errors.StudyManifestParsingError(
                    f"Study {self._study_prefix} references {item}, but no files were found. "
                    "Please check your manifest configuration."
                )
        return files

    def materialize_counts_builder_exports(self, stage_name: str = "all"):
        """Replaces refs to counts builders in the exports with the tables they contain

        Note that this modifies the manifest structure. It's assumed you will only need this
        during export, when you'll be working with a copy of the manifest object."""
        stage = self.get_stage(stage_name)
        for action in stage:
            if not action.get("type", "").startswith("export:"):
                continue
            new_tables = []
            found_configs = []
            for str_or_dict in action.get("tables", []):
                if isinstance(str_or_dict, dict):
                    continue
                if str_or_dict.endswith(".toml") or str_or_dict.endswith(".workflow"):
                    workflow = counts_utils.load_toml_config(self._study_path / str_or_dict)

                    for table, data in workflow["tables"].items():
                        new_tables.append(
                            {
                                "name": f"{self._study_prefix}__{table}",
                                "description": data.get("description"),
                            }
                        )
                    found_configs.append(str_or_dict)
            for config in found_configs:
                action["tables"].remove(config)
            for table in new_tables:
                action["tables"].append(table)

    def get_export_table_list(self, stage_name: str = "all") -> list[ManifestExport] | None:
        """Reads the exportable tables from the manifest

        :param stage_name: if present, just search the stages defined in the stage_name list
        :returns: An array of tuples (table, export type) to export from the manifest,
        or None if not found.
        """
        export_table_list = []
        stage = self.get_stage(stage_name)

        for action in stage:
            if not action.get("type", "").startswith("export:"):
                continue
            export_type = action["type"].split(":")[1]
            if export_type == "counts":
                # the aggregator is looking for the cube keyword, so we'll swap it out
                export_type = "cube"
            for str_or_dict in action.get("tables", []):
                table = str_or_dict.get("name")
                description = str_or_dict.get("description", None)
                if table.startswith(f"{self.get_study_prefix()}__"):
                    export_table_list.append(
                        ManifestExport(name=table, export_type=export_type, description=description)
                    )
                elif "__" in table:  # has a prefix, just the wrong one
                    raise errors.StudyManifestParsingError(
                        f"{table} in export list does not start with prefix "
                        f"{self.get_study_prefix()}__ - check your manifest file."
                    )
                else:
                    # Add the prefix for them (helpful in dynamic prefix cases where the prefix
                    # is not known ahead of time)
                    export_table_list.append(
                        ManifestExport(
                            name=f"{self.get_study_prefix()}__{table}",
                            export_type=export_type,
                            description=description,
                        )
                    )

        found_name = set()
        for export in export_table_list:
            if export.name in found_name:
                raise errors.StudyManifestParsingError(
                    f"Table {export.name} is defined in multiple export sections. Tables should "
                    "only be defined in one export section in the study manifest"
                )
            else:
                found_name.add(export.name)
        return export_table_list

    def has_stats(self):
        return self._has_stats

    def get_all_files(self, file_type: str, stage_name: str = "default"):
        """Convenience method for getting files of a type from a manifest"""
        files = self.get_file_list(stage_name)
        return [file for file in files if file.endswith(file_type)]

    def get_all_generators(self, stage_name: str = "default") -> list[str]:
        """Convenience method for getting builder-based files"""
        return self.get_all_files(".py", stage_name)

    def get_all_workflows(self, stage_name: str = "default") -> list[str]:
        """Convenience method for getting workflow config files"""
        return self.get_all_files(".toml", stage_name)

    def get_schema_aware_prefix_with_seperator(self) -> str:
        """Convenience method for getting the appropriate prefix for tables"""
        if self.get_dedicated_schema():
            return ""
        return f"{self.get_study_prefix()}__"

    def get_schema_aware_prefix(self) -> str:
        """Returns the appropriate prefix based on the presence of a dedicated schema"""
        if self.get_dedicated_schema():
            return ""
        return self.get_study_prefix()

    def copy_manifest(self, path: pathlib.Path):
        """Writes a copy of the manifest to the provided path.

        The intent of this is to get a copy of the manifest at runtime and copy it
        for purposes of exporting as part of an upload.
        """
        (path / self._study_prefix).mkdir(exist_ok=True, parents=True)
        shutil.copy(
            self._study_path / "manifest.toml", path / f"{self._study_prefix}/manifest.toml"
        )

    def write_manifest(self, path: pathlib.Path):
        if path.is_dir():
            path = path / "manifest.toml"
        path.parent.mkdir(exist_ok=True, parents=True)
        with open(path, "wb") as f:
            config = copy.deepcopy(self._study_config)
            # we'll remove the all key we auto created before writing out a copy
            config["stages"].pop("all", None)
            output = msgspec.toml.encode(config)
            f.write(output)

    ### Dynamic Python code support

    def _run_dynamic_script(self, filename: str, options: dict[str, str]) -> str:
        if not sys.executable:
            raise RuntimeError("Unknown Python executable, dynamic manifest values not supported")

        full_path = f"{self._study_path}/{filename}"
        option_args = [f"--{key}={value}" for key, value in options.items()]
        result = subprocess.run(  # noqa: S603
            [sys.executable, full_path, *option_args],
            check=True,
            capture_output=True,
        )

        return result.stdout.decode("utf8").strip()

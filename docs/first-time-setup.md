---
title: First Time Setup
parent: Library
nav_order: 1
# audience: clinical researcher or engineer familiar with project, working locally
# type: howto
---

# First Time Setup

## Prerequisites

1. Python 3.11 or later.
2. Access to an AWS cloud services account.
See the [AWS setup guide](./aws-setup.md) for more information on this.
3. An Athena database populated by
[Cumulus ETL](https://docs.smarthealthit.org/cumulus/etl/)
version 4.0 or later

## Installation

You can install directly from pypi by running:

`pip install cumulus-library`

## Command line usage

Installing adds a `cumulus-library` command for interacting with Athena.
It provides several actions for users:

- `build` will create new study tables, replacing previously created versions
(more information on this in [Creating studies](./example.md)).
- `clean` will remove studies from Athena, in case you no longer need them
- `export` will output the data in the tables to both a `.csv` and
`.parquet` file. The former is intended for human review, while the latter is
more compressed and should be preferred (if supported) for use when
loading data into analytics packages.
- `import` will re-insert a previously exported study into the database
- `upload` will send data you exported to the
[Cumulus Aggregator](https://docs.smarthealthit.org/cumulus/aggregator/)
- `generate-sql` and `generate-md` both create documentation artifacts, for
users authoring studies
- `version` will provide the installed version of `cumulus-library` and all present studies
- `install` lets you install official cumulus studies direct from the CLI (this is mostly for
when you're using cumulus-library in a container)

You can use `--target` to specify a specific study to be run. You can use `--study-dir`
with most arguments to target a directory where you are working on studies/working with
studies that aren't available to install with `pip`.

Several `pip` installable studies will automatically be added to the list of available
studies to run. See [study list](./study-list.md) for more details.

There are several other options - use `--help` or `action --help` to get a detailed list of commands.

We look for a number of environment variables, which if found, we will map to command line
arguments. If a command line argument is manually specified and an environment variable is
set, the argument takes precedence. This table shows the supported environment variables
and their associated CLI args:

| CLI arg | Environment variable |
| ------- | -------------------- |
| --data_path | CUMULUS_LIBRARY_DATA_PATH |
| --db_type | CUMULUS_LIBRARY_DB_TYPE |
| --id | CUMULUS_AGGREGATOR_ID |
| --load_ndjson_dir | CUMULUS_LIBRARY_LOAD_NDJSON_DIR |
| --profile | CUMULUS_LIBRARY_PROFILE |
| --region | CUMULUS_LIBRARY_REGION |
| --schema_name | CUMULUS_LIBRARY_SCHEMA_NAME |
| --database | CUMULUS_LIBRARY_DATABASE |
| --max_concurrent | CUMULUS_LIBRARY_MAX_CONCURRENT |
| --study_dir | CUMULUS_LIBRARY_STUDY_DIR |
| --umls_key | UMLS_API_KEY |
| --loinc_user | LOINC_USER |
| --loinc_password | LOINC_PASSWORD |
| --url | CUMULUS_AGGREGATOR_URL |
| --user | CUMULUS_AGGREGATOR_USER |
| --network | CUMULUS_AGGREGATOR_NETWORK |
| --work_group | CUMULUS_LIBRARY_WORKGROUP |
| --s3_staging_dir | CUMULUS_S3_STAGING_DIR |

## Example usage: building and exporting the core study

Let's walk through configuring and creating the core study in Athena. With
this completed, you'll be ready to move on to [Creating studies](./example.md)).

- First, follow the instructions in the readme of the 
[Sample Database](https://github.com/smart-on-fhir/cumulus-library-sample-database),
if you haven't already. Our following steps assume you use the default names and
deploy in Amazon's US-East zone.
- Configure your system to talk to AWS as mentioned in the [AWS setup guide](./aws-setup.md)
- Now we'll build the tables we'll need to run the core study. The `core` study 
creates tables for commonly used base FHIR resources like `Patient` and `Observation`.
To do this, run the following command:
```bash
cumulus-library build --target core
```
This usually takes around five minutes, but once it's done, you won't need to build
`core` again unless the data changes.
You should see some progress bars like this while the tables are being created:
```
Creating core study in db... ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ 100% 0:00:00
```
- You can use the AWS Athena console to view these tables directly, but you can also
download designated study artifacts. To do the latter, run the following command:
```bash
cumulus-library export --target core ./path/to/my/data/dir/
```
And this will download some example count aggregates to the `data_export` directory
inside of this repository. There's only a few tables, but this will give you an idea
of what kind of output to expect.

## Running via docker

We provide an official docker container you can elect to use for running Cumulus Library.
Any of the commands you see elsewhere in this documentation can be run via docker,
with the following adjustments:
- Generally the form of the command will be something like:
```bash
docker run --rm cumulus-library [otherargs]
 ```
- Cumulus library is normally used with studies that are distributed separately. You
can add those to the container in one of two ways:
  - Install those studies via pip on the host and then volume mount them to the container:
```bash
pip install cumulus-library-my-study
set CUMULUS_STUDY_PATH=$(python -c "import sysconfig; print(sysconfig.get_config_var('LIBDIR'))")
docker run --rm \
    --volume $CUMULUS_STUDY_PATH:/studies \
    smartonfhir/cumulus-library \
    [build/clean/export]
    -s /studies \
    [any other args]
```
  - Install those studies using the library's built in install command to add studies on each run:
```bash
docker run --rm \
    --entrypoint /bin/bash \
    smartonfhir/cumulus-library \
    -c "cumulus-library install -t [study] && cumulus-library [build/export/upload] -t [study] [any other args]"
```
  - Install these studies with cumulus-library and persist them for future runs with a bind mount
  [if you are using this approach, you must use the `/studies` directory inside the container:
```bash
docker run --rm \
    --volume ~/cumulus-library-studies:/studies \
    smartonfhir/cumulus-library install -t [study] -p /studies

docker run --rm \
    --volume ~/cumulus-library-studies:/studies \
    smartonfhir/cumulus-library build -t [study] [other study args]
```

## Next steps

Now that you are all set up, you can learn how to [create studies](./example.md) of your own!

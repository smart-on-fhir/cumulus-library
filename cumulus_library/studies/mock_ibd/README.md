# mock_ibd

An experiment (IHL-919): can one set of generic clinical event models carry what the IBD study
extracts with its own diagnosis, surgery and treatment models?

- The generic models are in `cumulus_library/builders/nlp/clinical_events.py`.
- `generate_schemas.py` narrows them to IBD conditions, procedures and medications.
- This page covers how the models were unified, how to run the study, and the gaps found.

## Status

| Done definition | Status |
|---|---|
| 1. Event atoms in the library's NLP utils | Done: all five event types |
| 2. Mock IBD study for conditions, procedures and medications | Done, tested on DuckDB with a mocked LLM |
| 3. Write-up of the gaps | Below, from comparing the models. Not yet checked against real notes |
| 4. Five patients and a random sample of their notes | Query written (`select_cohort.sql`). Not yet run on Athena |
| 5. Initial results | Not started, needs 4 |

## How events and SpanAugmentedMention fit together

An event is a container, and each of its attributes is a `SpanAugmentedMention` with spans of its
own. For "Denies prior colectomy. Stopped Remicade 2022-05-10 due to infusion reaction":

| Event | Attribute | Value | Span |
|---|---|---|---|
| Procedure | `concept` | `COLECTOMY` | colectomy |
| Procedure | `assertion` | `NEGATED` | Denies prior colectomy |
| Medication | `concept` | `ANTI_TNF` | Remicade |
| Medication | `medication_action` | `STOP` | Stopped Remicade |
| Medication | `event_date` | `2022-05-10` | 2022-05-10 |
| Medication | `change_reason` | `ADVERSE_EVENT` | due to infusion reaction |

What changed from the original sketch:

| Sketch | Now | Why |
|---|---|---|
| `evidence` | `spans` on each attribute | One quote can't show which words support which field |
| `text`, `date_text`, `dose_text`, `finding_text`, `value_text`, `attributed_to`, `adverse_event` | Spans of the matching attribute | The NLP driver only turns `spans` into character offsets. Any other string is stored in Athena as written, and could hold PHI |
| Drug name in `text` | `concept.drug_name` | Kept as text, because the class doesn't say which drug. The IBD study does the same with `rx_name` |
| `UNKNOWN`, `NOT_STATED` | `NOT_MENTIONED` | The library's existing value, which highlight tables can filter on |
| No vocabulary field | Studies add a `concept` enum, ending in `NONE_OF_THE_ABOVE` | This is the one part that each study supplies |
| Partial dates (`2021-03`) | Unchanged | The wide tables derive the IBD study's full date and precision from it |

`has_mention` means that the note has explicit wording for that attribute. An ordinary statement is
`AFFIRMED` with `has_mention` false. A negated event still has `has_mention` true on its concept.

## Running it

Build the `ibd` study in the same database first, at least through its `sample` stage. The cohort
reads `ibd__sample_task_diagnosis`, `ibd__sample_task_surgery` and `ibd__sample_task_medication`.
It doesn't need the ElasticSearch tables.

```sh
cumulus-library build --target mock_ibd \
  --db-type athena --database [database] --workgroup [workgroup] --profile [profile] \
  --note-dir [notes] --etl-phi-dir [phi dir] \
  --nlp-model gpt-oss-120b --nlp-provider [provider]
```

Use the model that the IBD study's results came from, so that differences come from the schema. The
sample is at most 45 notes, and each note is read three times (once per event type).

The results are in `mock_ibd__llm_condition_wide`, `mock_ibd__llm_procedure_wide` and
`mock_ibd__llm_medication_wide`, with matching `_highlights` tables for Label Studio.

## Gaps

### Conditions (`diagnosis.py`)

| IBD field | With events | Gap |
|---|---|---|
| `ibd_type` | `concept` | None for one event. The IBD model picks the latest subtype in the note, and SQL would have to |
| `ibd_diagnosis_date` | `event_date` | None for one event. "Earliest" becomes a `MIN` in SQL |
| `ibd_diagnosis_date_endoscopy` | `ENDOSCOPY` procedure event, or `diagnostic_basis = ENDOSCOPY` | **Partial.** Nothing links the endoscopy to the diagnosis it established |
| `age_at_diagnosis_months` | Only as a span ("at age 4") | **Missing.** No structured age |
| `ibd_activity` | `clinical_status` | None. Events also add `RESOLVED` |
| `ibd_severity` | `severity` | **Coarser.** Ranges round up, so `MILD_TO_MODERATE` becomes `MODERATE` |

### Procedures (`surgery.py`)

| IBD field | With events | Gap |
|---|---|---|
| `surgery` | `concept` | None. `ENDOSCOPY` is split out of `NON_QUALIFYING_SURGERY` |
| `surgery_date` and precision | `event_date` | None |
| Completed surgeries only | `is_patient_fact` in the wide table | None, if the LLM labels assertion correctly |

This is the closest fit. Events add planned and denied surgeries, outside care, and findings.

### Medications (`treatment.py`, version 8)

| IBD field | With events | Gap |
|---|---|---|
| One row per **course** | One row per **action** | **Biggest gap.** SQL must pair each START with its STOP, and undated or repeated actions make that ambiguous |
| `rx_name`, `rx_class` | `concept.drug_name`, `concept.concept` | None |
| `rx_start_date` | `event_date` of a `START` | **Partial.** "On Remicade since 2021" is a `CONTINUE`, which has nowhere to put the start date |
| `rx_start_timing` | `START` with `time_relation` or `assertion` | None: `OVERLAP` is a first dose at this visit, `HYPOTHETICAL` is planned |
| `EFFICACY_FAILURE` | `change_reason = INEFFECTIVE` | **Partial.** "Failed but still taking it" has no matching action, only `CONTINUE` or `MENTION` with a reason |
| `SAFETY_FAILURE` | `STOP` or `HOLD` with `ADVERSE_EVENT` | None |
| `NON_FAILURE_END` | `STOP` with any other stated reason | None. Events keep the reasons apart |
| `END_REASON_UNKNOWN` | `STOP` with `NOT_MENTIONED` | None |
| `rx_course_ended_bool`, `rx_stop_date` | An affirmed `STOP`, and its `event_date` | None |
| `rx_adverse_drug_events` (a list) | One `adverse_event` | **Partial.** A second event for the same action is lost. The categories themselves need a study vocabulary, as done here |

### All event types

- **Output size.** An event with nothing but defaults is 480 to 741 characters of JSON. An IBD
  treatment course is 426, and a surgery is 112. Medication notes will also have more events than
  courses. Check output tokens in the first run.
- **Short quotes match too much.** The driver records every place that a quote appears in the note,
  even inside other words. A span of "no" would match all over it. The prompt asks for the cue along
  with its concept ("denies prior surgery"), but nothing enforces that.
- **Repeated concepts.** For the same reason, a `concept` span of "Crohn's disease" points to every
  use in the note, not the one that this event came from.
- **The prompt matters as much as the schema.** The IBD study's shared prompt says not to count past
  history. This study's prompt asks for it, since filtering moves to SQL.

## Questions for the team

1. Should medications be one event per action, or one per course? IBD's lines of therapy are built on
   courses. Events are more general, but each study would need the same START/STOP pairing SQL.
2. Should `age` be added next to `event_date`? "Diagnosed at age 4" is common in pediatric notes.
3. Should `adverse_event` be a list?

## What to look at in the first results

1. Do the surgery events with `is_patient_fact` match `ibd__llm_surgery_wide` for the same notes?
2. How often are START and STOP both present and dated for a drug, compared with `rx_start_date` and
   `rx_stop_date` in `ibd__llm_treatment_wide`?
3. Are any `assertion` spans a bare cue word, or matched in several places?
4. How many output tokens does each note take, for each event type?

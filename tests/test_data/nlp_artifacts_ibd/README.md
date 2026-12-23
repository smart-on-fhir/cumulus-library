# IBD parity fixtures for the NLP model artifact generators

`test_model_artifacts_ibd_parity.py` checks that `cumulus_library.builders.nlp`'s
`render_json_schema` and `render_model_summary` reproduce the files the IBD study generated with
its own `create_schema.py` and `create_model_summary.py`.

These started as copies of IBD's `llm/models/`, `llm/schemas/` and `llm/summaries/` as of IBD
commit `65f9558`. Treatment was refreshed to task version 8, as of IBD commit `63184b5`, to match
`nlp_flatten_ibd`. Minor modifications to the fixture files that were needed.
- **The models use the library's primitives.** This produces a few minor discrepencies - namely, 
  `DatePrecision` here has docstring and IBD's doesn't. Updates were made accordingly.
- **The models follow this repo's ruff rules.** They're formatted, and long description strings
  are split, which doesn't change their values. But we do reformat the files. Treatment is the
  exception: it keeps IBD's line breaks and leaves out IBD's comments.

The tests here use three tasks to cover every branch of the summary renderer between them:

- treatment: nested lists of models, enums, `DatePrecision`, optional fields
- mayo_score: integers with `ge`/`le` bounds
- inflammation_lab (built on `lab_base`): floats

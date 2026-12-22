---
title: Workflows
parent: Library
nav_order: 8
has_children: true
# audience: Clinical researchers interested in publications
# type: reference
---

# Workflow reference

This page contains detailed documentation on table building utilities provided 
for use in Cumulus studies.

## Specific workflows

- [Counts](workflows/counts.md)
- [File Upload](workflows/file-upload.md)
- [Interquartile Range](workflows/iqr.md)
- [NLP](workflows/nlp.md)
- [NLP Tables](workflows/nlp-tables.md) (wide and highlight tables built from NLP results)
- [Valueset Compilation](workflows/valueset.md)

## General usage guidelines

You can invoke a workflow from your study's manifest the same way that you
would run SQL or python files. All toml files in a manifest's study list are
assumed to be workflow configurations. You can also use the `.workflow` extension
to make it more explicit what the file is for (versus being a submanifest).

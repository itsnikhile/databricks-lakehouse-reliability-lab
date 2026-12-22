# Contributing

This is a personal proof project. Issues and suggestions are welcome after the
repository is published.

Rules for changes:

- Keep synthetic data only. Do not add employer, client, or personal data.
- Every number in the README must match `results/results.json` or a saved
  Databricks run output.
- Label local simulation results separately from Databricks workspace results.
- Run `python scripts/run_local_proof.py --results-dir results` and
  `python -m unittest discover -s tests -v` before opening a pull request.
- Use plain hyphens only. Do not use em dash or en dash characters.

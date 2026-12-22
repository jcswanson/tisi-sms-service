# Branch Notes — `fix/clean-response-preserve-urls`

## Purpose
Fix `clean_response` so URLs and ordinary punctuation are preserved while Markdown formatting and numeric citations are removed cleanly.

## Why This Matters
- Previously, `re.sub(r'[*#`_~]', '', text)` deleted every `*`, `#`, backtick, `_`, and `~` globally. That broke URLs containing underscores, anchors, or tildes (e.g., `https://en.wikipedia.org/wiki/Los_Angeles#History` became a 404) and mangled normal text like `#1`, `~10 minutes`, and `snake_case`.

## What Changed
- `lambda_function.py`:
  - Unwraps Markdown links `[label](https://...)` into `label (https://...)`.
  - Protects URLs with null-delimited placeholders before stripping Markdown.
  - Strips only real Markdown syntax (line-start `#` headings, paired `**`/`__`/`*`/`_`/`~~`/backticks, and numeric citations `[1]`).
  - Restores protected URLs and normalizes whitespace.
- `tests/test_clean_response.py`: Unit tests covering URLs with `_`, `#`, `~`, query params, Markdown links, headings/formatting/citations, and normal punctuation.

## How to Test & Verify
```bash
pytest -v tests/test_clean_response.py
```

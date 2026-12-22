# Branch Notes — `fix/privacy-logging-and-dead-code`

## Purpose
Remove user PII and message contents from CloudWatch logs, lower Powertools debug sampling to `0.0` by default, delete dead Cognito code, and bring `README.md` in line with the DynamoDB-only architecture.

## Why This Matters
- Previously, CloudWatch logged user `phone`, `email`, `query`, and `response` with `sampling_rate=0.8`, contradicting the privacy commitment not to store queries.
- Commented-out Cognito code and outdated README references caused confusion about required environment variables and IAM permissions.

## What Changed
- `lambda_function.py`:
  - Added `_hash_identifier` (12-char SHA-256 prefix) and replaced `phone`/`email`/`query`/`response` log fields with `user_hash`, `query_length`, and `response_length`.
  - Replaced hardcoded `sampling_rate=0.8` with `LOG_SAMPLING_RATE` env var (default `0.0`).
  - Removed commented-out Cognito code and unused imports (`json`, `logging`, `ClientError`).
- `README.md`: Updated architecture, environment variables, and DynamoDB schema; removed sample CloudWatch logs containing queries and phone numbers.
- `tests/test_privacy_logging.py`: Unit tests verifying default/env `LOG_SAMPLING_RATE` and asserting no PII or query/response text appears in logs.
- `AWS_SETUP.md`: Steps to clean up stale `COGNITO_USER_POOL_ID`, set `LOG_SAMPLING_RATE`, and configure CloudWatch log retention.

## How to Test & Verify
```bash
pytest -v tests/test_privacy_logging.py
```

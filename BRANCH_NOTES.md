# Branch Notes — `fix/auth-cache-negative-and-errors`

## Purpose
Prevent newly subscribed users and transient DynamoDB errors from being locked out for 15 minutes by the in-memory authorization cache.

## Why This Matters
- Previously, `dynamodb_auth_cache` cached `(False, None)` results and DynamoDB exceptions for 900 seconds (15 minutes). A user who just paid via Stripe or hit a momentary DynamoDB error was blocked for up to 15 minutes.

## What Changed
- `lambda_function.py`:
  - Reduced `dynamodb_auth_cache` TTL from 900s to 120s (configurable via optional `AUTH_CACHE_TTL_SECONDS` env var).
  - Removed caching of negative lookups (unknown phone, inactive subscription, service phone mismatch) and DynamoDB exceptions so only positive (`True`) authorizations are cached.
- `tests/test_auth_cache.py`: Unit tests verifying the 120s default TTL, positive caching, non-caching of negative results, and non-caching of DynamoDB errors.

## How to Test & Verify
```bash
pytest -v tests/test_auth_cache.py
```

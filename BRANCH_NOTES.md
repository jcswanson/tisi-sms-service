# Branch Notes — `fix/sms-keywords-and-inactive-reply`

## Purpose
Implement real `STOP`, `HELP`, and `JOIN`/`START` SMS keyword handling and replace silent drops for inactive/unauthorized users with a rate-limited, helpful reply.

## Why This Matters
- Previously, `handle_keywords` returned `True` for `STOP`, `HELP`, and `JOIN` without updating DynamoDB or replying. Users texting `STOP` remained active and received no opt-out confirmation, creating a CTIA/10DLC carrier compliance risk.
- Inactive or unsubscribed users previously received total silence instead of guidance on how to subscribe or fix billing.

## What Changed
- `lambda_function.py`:
  - `STOP`: Looks up the user via `phoneNumber-index`, sets `optedOut = True` and `optedOutAt` in DynamoDB, clears the auth cache entry, and sends a standard CTIA opt-out confirmation SMS.
  - `is_user_authorized_dynamodb_only`: Blocks users with `optedOut == True`.
  - `HELP`: Sends a help/support reply referencing `textitsearchit.com` and opt-out instructions.
  - `JOIN`/`START`: Clears `optedOut` in DynamoDB and replies with active confirmation or a link to subscribe/reactivate at `textitsearchit.com`.
  - `send_inactive_user_notice_if_allowed`: Sends a polite reply directing inactive/unauthorized users to `textitsearchit.com`, rate-limited to once per `INACTIVE_NOTICE_COOLDOWN_HOURS` (default 24h) and never sent to opted-out users.
- `tests/test_keywords_and_inactive_reply.py`: Unit tests covering `STOP`, opted-out blocking, `HELP`, `JOIN`/`START`, and 24h rate-limited inactive replies.
- `AWS_SETUP.md`: Step-by-step IAM and deployment instructions for AWS.

## How to Test & Verify
```bash
pytest -v tests/test_keywords_and_inactive_reply.py
```

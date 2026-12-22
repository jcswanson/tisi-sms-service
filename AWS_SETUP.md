# AWS Setup Guide — `fix/auth-cache-negative-and-errors`

This branch lowers the positive authorization cache TTL to 120 seconds (configurable via `AUTH_CACHE_TTL_SECONDS`) and stops caching negative results or DynamoDB errors so newly subscribed users and transient errors are not locked out for 15 minutes.

## 1. Optional Environment Variable

| Variable | Default | Description |
|---|---|---|
| `AUTH_CACHE_TTL_SECONDS` | `120` | Cache TTL in seconds for positive (`True`) DynamoDB authorization results. |

### AWS Console
1. Open **AWS Lambda** → select your `tisi-sms-service` function.
2. Go to **Configuration** → **Environment variables** → **Edit**.
3. Optionally add `AUTH_CACHE_TTL_SECONDS` (for example, `120`).
4. Click **Save**.

## 2. Deploy the Updated Lambda Code

### AWS Console
1. Zip `lambda_function.py` (or deploy via your CI/CD pipeline).
2. In **AWS Lambda** → **Code** → **Upload from** → **.zip file**, upload the updated package and click **Deploy**.

# AWS Setup Guide — `fix/privacy-logging-and-dead-code`

This branch removes PII (`phone`, `email`, `query`, `response`) from CloudWatch logs, lowers Powertools `sampling_rate` to `0.0` by default (configurable via `LOG_SAMPLING_RATE`), removes dead Cognito code, and updates `README.md`.

## 1. Update Lambda Environment Variables

| Variable | Recommended Value | Action |
|---|---|---|
| `LOG_SAMPLING_RATE` | `0.0` | Add (optional; defaults to `0.0`). Only raise temporarily when debugging. |
| `COGNITO_USER_POOL_ID` | *(remove)* | Remove if still present — Cognito is no longer used by this Lambda. |

### AWS Console
1. Open **AWS Lambda** → select your `tisi-sms-service` function.
2. Go to **Configuration** → **Environment variables** → **Edit**.
3. Add `LOG_SAMPLING_RATE` = `0.0` and delete `COGNITO_USER_POOL_ID` if present.
4. Click **Save**.

## 2. Set CloudWatch Log Retention (Recommended)

### AWS Console
1. Open **Amazon CloudWatch** → **Logs** → **Log groups**.
2. Select `/aws/lambda/<your-tisi-sms-service-function-name>`.
3. Click **Actions** → **Edit retention setting** and pick a finite retention window (e.g. **14 days** or **30 days**) instead of *Never expire*.

## 3. Deploy the Updated Lambda Code
1. Zip `lambda_function.py` (or deploy via your CI/CD pipeline).
2. Upload in **AWS Lambda** → **Code** → **Upload from** → **.zip file** and click **Deploy**.

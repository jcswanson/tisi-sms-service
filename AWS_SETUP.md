# AWS Setup Guide — `fix/clean-response-preserve-urls`

This branch fixes `clean_response` so URLs (including `_`, `#`, `~`, and query strings) and normal punctuation (`#1`, `~10 minutes`, `snake_case`) are preserved while Markdown syntax and numeric citations are removed.

## 1. Environment Variables / IAM
No new environment variables or IAM permissions are required.

## 2. Deploy the Updated Lambda Code

### AWS Console
1. Zip `lambda_function.py` (or deploy via your CI/CD pipeline).
2. Open **AWS Lambda** → select your `tisi-sms-service` function.
3. Go to **Code** → **Upload from** → **.zip file**, upload the updated package, and click **Deploy**.
4. Test with a query that returns a URL containing underscores or hash anchors (e.g. a Wikipedia link).

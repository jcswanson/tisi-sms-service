# AWS Setup Guide — `fix/sms-keywords-and-inactive-reply`

This branch adds CTIA-compliant `STOP`, `HELP`, and `JOIN`/`START` keyword handling (persisting `optedOut` in DynamoDB) and sends a rate-limited reply to inactive/unauthorized users.

## 1. Verify IAM Role Permissions for the Lambda Function

The `tisi-sms-service` Lambda execution role now writes `optedOut`, `optedOutAt`, and `lastInactiveNoticeSent` attributes back to your DynamoDB table (`TisiUsers`).

### AWS Console
1. Open **AWS Lambda** → select your `tisi-sms-service` function.
2. Go to **Configuration** → **Permissions** and click the **Execution role** name to open it in IAM.
3. Verify the role has the following permissions on your DynamoDB table and SNS:
   - `dynamodb:Query` on `arn:aws:dynamodb:<region>:<account-id>:table/<DYNAMODB_TABLE_NAME>/index/phoneNumber-index`
   - `dynamodb:UpdateItem` on `arn:aws:dynamodb:<region>:<account-id>:table/<DYNAMODB_TABLE_NAME>`
   - `sns:Publish`
4. If `dynamodb:UpdateItem` is missing, click **Add permissions** → **Create inline policy** (or edit the existing DynamoDB policy) and add `dynamodb:UpdateItem` for your `TisiUsers` table ARN.

## 2. Optional Environment Variable

| Variable | Default | Description |
|---|---|---|
| `INACTIVE_NOTICE_COOLDOWN_HOURS` | `24` | Minimum hours between inactive-subscription reminder texts sent to the same phone number. |

### AWS Console
1. Open **AWS Lambda** → your function → **Configuration** → **Environment variables** → **Edit**.
2. Optionally add `INACTIVE_NOTICE_COOLDOWN_HOURS` (e.g. `24`).
3. Click **Save**.

## 3. Deploy the Updated Lambda Code

### AWS Console
1. Zip `lambda_function.py` (or deploy via your CI/CD / SAM pipeline).
2. In **AWS Lambda** → **Code** → **Upload from** → **.zip file**, upload the package.
3. Click **Deploy** and test with `STOP`, `HELP`, `JOIN`, and an inactive-user SMS.

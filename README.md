# Text It Search It — SMS Service

AWS Lambda function that processes incoming SMS messages via Amazon SNS, authorizes active subscribers against DynamoDB (`TisiUsers`), queries Perplexity AI (`sonar`), and replies via Amazon SNS.

## Architecture
- **Trigger**: Amazon SNS (incoming SMS)
- **Authorization**: Direct DynamoDB GSI query (`phoneNumber-index`) on `TisiUsers` (no Cognito lookup)
- **AI Search**: Perplexity AI (`sonar`) via pooled `urllib3` HTTP client
- **Reply**: Amazon SNS transactional SMS
- **Observability & Privacy**: Structured JSON logging via AWS Lambda Powertools with non-reversible `user_hash` correlation. User queries, responses, phone numbers, and emails are **not** written to CloudWatch logs.

## Environment Variables
| Variable | Required | Default | Description |
|---|---|---|---|
| `PERPLEXITY_API_URL` | Yes | — | Perplexity AI chat completions endpoint. |
| `PERPLEXITY_API_KEY` | Yes | — | Perplexity AI API key. |
| `DYNAMODB_TABLE_NAME` | Yes | — | DynamoDB table name (e.g. `TisiUsers`). |
| `LOG_SAMPLING_RATE` | No | `0.0` | Powertools debug log sampling rate (`0.0`–`1.0`). Keep at `0.0` in production. |

## DynamoDB Schema (`TisiUsers`)
- Primary key: `id` (String)
- Global Secondary Index: `phoneNumber-index` (Partition key: `phoneNumber`, String)
- Relevant attributes: `phoneNumber`, `subscriptionStatus`, `servicePhoneNumber`, `email`

## Running Tests
```bash
pytest -v
```

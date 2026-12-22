import importlib
import json
import os
import sys
import types
from datetime import datetime, timezone, timedelta
from unittest.mock import MagicMock

import pytest


def _load_sms_module(monkeypatch):
    monkeypatch.setenv("PERPLEXITY_API_URL", "https://api.perplexity.ai/chat/completions")
    monkeypatch.setenv("PERPLEXITY_API_KEY", "test-key")
    monkeypatch.setenv("DYNAMODB_TABLE_NAME", "TisiUsers")

    # Stub optional runtime dependencies not installed in local test env
    mock_table = MagicMock()
    mock_ddb = MagicMock()
    mock_ddb.Table.return_value = mock_table
    mock_sns = MagicMock()

    boto3_mod = types.ModuleType("boto3")
    boto3_mod.resource = MagicMock(return_value=mock_ddb)
    boto3_mod.client = MagicMock(return_value=mock_sns)

    botocore_mod = types.ModuleType("botocore")
    botocore_exc = types.ModuleType("botocore.exceptions")
    class ClientError(Exception):
        pass
    botocore_exc.ClientError = ClientError

    powertools_mod = types.ModuleType("aws_lambda_powertools")
    class _Logger:
        def __init__(self, *a, **kw): pass
        def info(self, *a, **kw): pass
        def warning(self, *a, **kw): pass
        def error(self, *a, **kw): pass
        def inject_lambda_context(self, fn): return fn
    class _Tracer:
        def __init__(self, *a, **kw): pass
        def capture_lambda_handler(self, fn): return fn
    class _Metrics:
        def __init__(self, *a, **kw): pass
        def add_metric(self, *a, **kw): pass
        def log_metrics(self, fn): return fn
    powertools_mod.Logger = _Logger
    powertools_mod.Tracer = _Tracer
    powertools_mod.Metrics = _Metrics

    metrics_mod = types.ModuleType("aws_lambda_powertools.metrics")
    class MetricUnit:
        Count = "Count"
    metrics_mod.MetricUnit = MetricUnit

    cachetools_mod = types.ModuleType("cachetools")
    class TTLCache(dict):
        def __init__(self, maxsize=100, ttl=60):
            super().__init__()
            self.maxsize = maxsize
            self.ttl = ttl
    cachetools_mod.TTLCache = TTLCache

    urllib3_mod = types.ModuleType("urllib3")
    urllib3_mod.PoolManager = MagicMock()
    urllib3_mod.Timeout = MagicMock()
    urllib3_util = types.ModuleType("urllib3.util")
    urllib3_retry = types.ModuleType("urllib3.util.retry")
    urllib3_retry.Retry = MagicMock()

    for name, mod in [
        ("boto3", boto3_mod),
        ("botocore", botocore_mod),
        ("botocore.exceptions", botocore_exc),
        ("aws_lambda_powertools", powertools_mod),
        ("aws_lambda_powertools.metrics", metrics_mod),
        ("cachetools", cachetools_mod),
        ("urllib3", urllib3_mod),
        ("urllib3.util", urllib3_util),
        ("urllib3.util.retry", urllib3_retry),
    ]:
        monkeypatch.setitem(sys.modules, name, mod)

    repo_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    if repo_dir not in sys.path:
        sys.path.insert(0, repo_dir)
    sys.modules.pop("lambda_function", None)
    mod = importlib.import_module("lambda_function")
    return mod, mock_table, mock_sns


def _sns_event(phone, body, dest="+12566175743"):
    return {
        "Records": [{
            "Sns": {
                "Message": json.dumps({
                    "originationNumber": phone,
                    "messageBody": body,
                    "destinationNumber": dest,
                })
            }
        }]
    }


def _ctx():
    ctx = MagicMock()
    ctx.aws_request_id = "req-123"
    ctx.function_version = "12"
    ctx.log_stream_name = "2026/12/22/[12]abc"
    return ctx


def test_stop_keyword_sets_opted_out_and_sends_confirmation(monkeypatch):
    mod, mock_table, mock_sns = _load_sms_module(monkeypatch)
    mock_table.query.return_value = {"Items": [{"id": "user-1", "subscriptionStatus": "active"}]}

    resp = mod.lambda_handler(_sns_event("+15551234567", "STOP"), _ctx())

    assert resp["statusCode"] == 200
    mock_table.update_item.assert_called_once()
    kwargs = mock_table.update_item.call_args.kwargs
    assert kwargs["Key"] == {"id": "user-1"}
    assert kwargs["ExpressionAttributeValues"][":opted_out"] is True
    mock_sns.publish.assert_called_once()
    assert "unsubscribed" in mock_sns.publish.call_args.kwargs["Message"].lower()


def test_opted_out_user_is_blocked_and_receives_no_inactive_reply(monkeypatch):
    mod, mock_table, mock_sns = _load_sms_module(monkeypatch)
    mock_table.query.return_value = {
        "Items": [{"id": "user-1", "subscriptionStatus": "active", "optedOut": True}]
    }

    resp = mod.lambda_handler(_sns_event("+15551234567", "What is the weather?"), _ctx())

    assert resp["statusCode"] == 403
    mock_sns.publish.assert_not_called()


def test_help_keyword_sends_help_reply(monkeypatch):
    mod, mock_table, mock_sns = _load_sms_module(monkeypatch)

    resp = mod.lambda_handler(_sns_event("+15551234567", "  help "), _ctx())

    assert resp["statusCode"] == 200
    mock_sns.publish.assert_called_once()
    assert "textitsearchit.com" in mock_sns.publish.call_args.kwargs["Message"]


def test_join_clears_opted_out_and_replies(monkeypatch):
    mod, mock_table, mock_sns = _load_sms_module(monkeypatch)
    mock_table.query.return_value = {
        "Items": [{"id": "user-1", "subscriptionStatus": "active", "optedOut": True}]
    }

    resp = mod.lambda_handler(_sns_event("+15551234567", "START"), _ctx())

    assert resp["statusCode"] == 200
    kwargs = mock_table.update_item.call_args.kwargs
    assert kwargs["ExpressionAttributeValues"][":opted_out"] is False
    mock_sns.publish.assert_called_once()
    assert "welcome back" in mock_sns.publish.call_args.kwargs["Message"].lower()


def test_inactive_user_gets_rate_limited_reply(monkeypatch):
    mod, mock_table, mock_sns = _load_sms_module(monkeypatch)
    # First time: inactive user with no previous notice
    mock_table.query.return_value = {
        "Items": [{"id": "user-2", "subscriptionStatus": "inactive"}]
    }

    resp1 = mod.lambda_handler(_sns_event("+15559990000", "Hello?"), _ctx())
    assert resp1["statusCode"] == 403
    assert mock_sns.publish.call_count == 1
    assert "textitsearchit.com" in mock_sns.publish.call_args.kwargs["Message"]

    # Second time within 24h: lastInactiveNoticeSent is recent -> no second SMS
    recent_ts = (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()
    mock_table.query.return_value = {
        "Items": [{"id": "user-2", "subscriptionStatus": "inactive", "lastInactiveNoticeSent": recent_ts}]
    }
    resp2 = mod.lambda_handler(_sns_event("+15559990000", "Hello again?"), _ctx())
    assert resp2["statusCode"] == 403
    assert mock_sns.publish.call_count == 1

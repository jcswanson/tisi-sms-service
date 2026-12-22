import importlib
import os
import sys
import types
from unittest.mock import MagicMock


def _load_sms_module(monkeypatch):
    monkeypatch.setenv("PERPLEXITY_API_URL", "https://api.perplexity.ai/chat/completions")
    monkeypatch.setenv("PERPLEXITY_API_KEY", "test-key")
    monkeypatch.setenv("DYNAMODB_TABLE_NAME", "TisiUsers")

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
    return mod, mock_table


def test_default_auth_cache_ttl_is_120s(monkeypatch):
    mod, _ = _load_sms_module(monkeypatch)
    assert mod.dynamodb_auth_cache.ttl == 120


def test_positive_auth_is_cached(monkeypatch):
    mod, mock_table = _load_sms_module(monkeypatch)
    mock_table.query.return_value = {
        "Items": [{"subscriptionStatus": "active", "email": "a@b.com"}]
    }

    res1 = mod.is_user_authorized_dynamodb_only("+15551112222", "+12566175743", "tx-1")
    res2 = mod.is_user_authorized_dynamodb_only("+15551112222", "+12566175743", "tx-2")

    assert res1 == (True, "a@b.com")
    assert res2 == (True, "a@b.com")
    assert mock_table.query.call_count == 1


def test_negative_auth_not_cached(monkeypatch):
    mod, mock_table = _load_sms_module(monkeypatch)
    mock_table.query.side_effect = [
        {"Items": [{"subscriptionStatus": "inactive", "email": "a@b.com"}]},
        {"Items": [{"subscriptionStatus": "active", "email": "a@b.com"}]},
    ]

    res1 = mod.is_user_authorized_dynamodb_only("+15551112222", "+12566175743", "tx-1")
    res2 = mod.is_user_authorized_dynamodb_only("+15551112222", "+12566175743", "tx-2")

    assert res1 == (False, None)
    assert res2 == (True, "a@b.com")
    assert mock_table.query.call_count == 2


def test_dynamodb_error_not_cached(monkeypatch):
    mod, mock_table = _load_sms_module(monkeypatch)
    mock_table.query.side_effect = [
        RuntimeError("transient DynamoDB error"),
        {"Items": [{"subscriptionStatus": "active", "email": "a@b.com"}]},
    ]

    res1 = mod.is_user_authorized_dynamodb_only("+15551112222", "+12566175743", "tx-1")
    res2 = mod.is_user_authorized_dynamodb_only("+15551112222", "+12566175743", "tx-2")

    assert res1 == (False, None)
    assert res2 == (True, "a@b.com")
    assert mock_table.query.call_count == 2

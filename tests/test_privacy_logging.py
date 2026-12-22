import importlib
import json
import os
import sys
import types
from unittest.mock import MagicMock


def _load_sms_module(monkeypatch, sampling_rate=None):
    monkeypatch.setenv("PERPLEXITY_API_URL", "https://api.perplexity.ai/chat/completions")
    monkeypatch.setenv("PERPLEXITY_API_KEY", "test-key")
    monkeypatch.setenv("DYNAMODB_TABLE_NAME", "TisiUsers")
    if sampling_rate is None:
        monkeypatch.delenv("LOG_SAMPLING_RATE", raising=False)
    else:
        monkeypatch.setenv("LOG_SAMPLING_RATE", str(sampling_rate))

    captured_logs = []
    init_kwargs = {}

    mock_table = MagicMock()
    mock_ddb = MagicMock()
    mock_ddb.Table.return_value = mock_table
    mock_sns = MagicMock()

    boto3_mod = types.ModuleType("boto3")
    boto3_mod.resource = MagicMock(return_value=mock_ddb)
    boto3_mod.client = MagicMock(return_value=mock_sns)

    powertools_mod = types.ModuleType("aws_lambda_powertools")
    class _Logger:
        def __init__(self, *a, **kw):
            init_kwargs.update(kw)
        def _rec(self, level, msg, extra=None):
            captured_logs.append((level, msg, extra or {}))
        def info(self, msg, extra=None): self._rec("INFO", msg, extra)
        def warning(self, msg, extra=None): self._rec("WARNING", msg, extra)
        def error(self, msg, extra=None): self._rec("ERROR", msg, extra)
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
    cachetools_mod.TTLCache = TTLCache

    urllib3_mod = types.ModuleType("urllib3")
    mock_http = MagicMock()
    urllib3_mod.PoolManager = MagicMock(return_value=mock_http)
    urllib3_mod.Timeout = MagicMock()
    urllib3_util = types.ModuleType("urllib3.util")
    urllib3_retry = types.ModuleType("urllib3.util.retry")
    urllib3_retry.Retry = MagicMock()

    for name, mod in [
        ("boto3", boto3_mod),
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
    return mod, mock_table, mock_http, captured_logs, init_kwargs


def test_default_log_sampling_rate_is_zero(monkeypatch):
    _, _, _, _, init_kwargs = _load_sms_module(monkeypatch)
    assert init_kwargs["sampling_rate"] == 0.0


def test_custom_log_sampling_rate_from_env(monkeypatch):
    _, _, _, _, init_kwargs = _load_sms_module(monkeypatch, sampling_rate="0.05")
    assert init_kwargs["sampling_rate"] == 0.05


def test_no_pii_or_query_in_logs(monkeypatch):
    mod, mock_table, mock_http, captured_logs, _ = _load_sms_module(monkeypatch)
    mock_table.query.return_value = {
        "Items": [{"subscriptionStatus": "active", "email": "secret@example.com"}]
    }
    mock_resp = MagicMock()
    mock_resp.status = 200
    mock_resp.data = json.dumps({
        "choices": [{"message": {"content": "Secret medical answer for user."}}]
    }).encode("utf-8")
    mock_http.request.return_value = mock_resp

    event = {
        "Records": [{
            "Sns": {
                "Message": json.dumps({
                    "originationNumber": "+15558675309",
                    "messageBody": "My private health question",
                    "destinationNumber": "+12566175743",
                })
            }
        }]
    }
    ctx = MagicMock()
    ctx.aws_request_id = "req-priv-1"
    ctx.function_version = "12"
    ctx.log_stream_name = "2026/12/22/[12]xyz"

    resp = mod.lambda_handler(event, ctx)
    assert resp["statusCode"] == 200

    serialized = json.dumps(captured_logs)
    assert "+15558675309" not in serialized
    assert "secret@example.com" not in serialized
    assert "My private health question" not in serialized
    assert "Secret medical answer" not in serialized
    assert any("user_hash" in extra for _, _, extra in captured_logs)

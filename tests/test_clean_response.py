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
    return importlib.import_module("lambda_function")


def test_preserves_urls_with_underscores_hashes_and_tildes(monkeypatch):
    mod = _load_sms_module(monkeypatch)
    raw = "See https://en.wikipedia.org/wiki/Los_Angeles#History and https://example.com/~user?utm_source=sms_app [1]."
    cleaned = mod.clean_response(raw)
    assert "https://en.wikipedia.org/wiki/Los_Angeles#History" in cleaned
    assert "https://example.com/~user?utm_source=sms_app" in cleaned
    assert "[1]" not in cleaned


def test_unwraps_markdown_links_and_strips_markdown_syntax(monkeypatch):
    mod = _load_sms_module(monkeypatch)
    raw = "## Summary\nRead **bold**, _italic_, ~~old~~, and `code` at [Wiki](https://en.wikipedia.org/wiki/Los_Angeles#Climate)[2]."
    cleaned = mod.clean_response(raw)
    assert cleaned == "Summary Read bold, italic, old, and code at Wiki (https://en.wikipedia.org/wiki/Los_Angeles#Climate)."


def test_preserves_non_markdown_punctuation(monkeypatch):
    mod = _load_sms_module(monkeypatch)
    raw = "Ranked #1 in ~10 minutes with snake_case_name."
    cleaned = mod.clean_response(raw)
    assert cleaned == "Ranked #1 in ~10 minutes with snake_case_name."

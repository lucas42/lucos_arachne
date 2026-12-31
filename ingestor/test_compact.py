"""Tests for compact.py — TDB2 compaction triggering."""
import os
import sys
import types
from unittest.mock import MagicMock, patch

os.environ.setdefault("APP_ORIGIN", "https://arachne.example.com")
os.environ.setdefault("KEY_LUCOS_ARACHNE", "test-key")
# Required by the real loganne client (imported in the real-transport test below)
os.environ.setdefault("SYSTEM", "lucos_arachne")
os.environ.setdefault("LOGANNE_ENDPOINT", "http://stub-loganne/events")
os.environ.setdefault("KEY_LUCOS_LOGANNE", "test-key")

_update_loganne_mock = MagicMock()
_update_schedule_tracker_mock = MagicMock()

for mod_name, attrs in [
    ("loganne", {"updateLoganne": _update_loganne_mock}),
    ("schedule_tracker", {"updateScheduleTracker": _update_schedule_tracker_mock}),
]:
    stub = types.ModuleType(mod_name)
    for attr, val in attrs.items():
        setattr(stub, attr, val)
    sys.modules[mod_name] = stub

_stub_mod_names = ["loganne", "schedule_tracker"]

import compact

for _mod_name in _stub_mod_names:
    sys.modules.pop(_mod_name, None)


def _reset_mocks():
    _update_loganne_mock.reset_mock(side_effect=True, return_value=True)
    _update_schedule_tracker_mock.reset_mock(side_effect=True, return_value=True)


def _ok_response():
    resp = MagicMock()
    resp.ok = True
    resp.raise_for_status = MagicMock()
    return resp


def _error_response():
    resp = MagicMock()
    resp.ok = False
    resp.raise_for_status.side_effect = Exception("503 Service Unavailable")
    return resp


# ---------------------------------------------------------------------------
# Happy path
# ---------------------------------------------------------------------------

def test_compaction_posts_to_fuseki_admin_endpoint():
    """run_compaction POSTs to the correct Fuseki compact endpoint."""
    _reset_mocks()
    with patch("requests.post", return_value=_ok_response()) as mock_post:
        compact.run_compaction()
    url = mock_post.call_args.args[0]
    assert url == "http://triplestore:3030/$/compact/raw_arachne"


def test_compaction_sets_deleteold_param():
    """run_compaction passes deleteOld=true query parameter."""
    _reset_mocks()
    with patch("requests.post", return_value=_ok_response()) as mock_post:
        compact.run_compaction()
    params = mock_post.call_args.kwargs.get("params", {})
    assert params.get("deleteOld") == "true"


def test_compaction_uses_basic_auth():
    """run_compaction authenticates with basic auth credentials."""
    _reset_mocks()
    with patch("requests.post", return_value=_ok_response()) as mock_post:
        compact.run_compaction()
    auth = mock_post.call_args.kwargs.get("auth")
    assert auth is not None
    assert auth[0] == "lucos_arachne"


def test_compaction_reports_success_to_schedule_tracker():
    """run_compaction calls updateScheduleTracker with v2 fields on success."""
    _reset_mocks()
    with patch("requests.post", return_value=_ok_response()):
        compact.run_compaction()
    _update_schedule_tracker_mock.assert_called_once_with(
        success=True, system="lucos_arachne", job_name="compaction", frequency=compact.FREQUENCY_SECONDS
    )


def test_compaction_frequency_matches_weekly_cron():
    """FREQUENCY_SECONDS must match the cron interval. Compaction runs weekly
    (Sundays 03:30 UTC), so this should be one week in seconds. Schedule-tracker
    derives its own alert threshold from the value we pass — we report our true
    cadence and let it decide rather than fudging frequency to chase a desired
    threshold."""
    assert compact.FREQUENCY_SECONDS == 7 * 24 * 60 * 60


def test_compaction_emits_loganne_event():
    """run_compaction emits a tripleStoreCompaction Loganne event on success."""
    _reset_mocks()
    with patch("requests.post", return_value=_ok_response()):
        compact.run_compaction()
    _update_loganne_mock.assert_called_once()
    call_kwargs = _update_loganne_mock.call_args.kwargs
    assert call_kwargs.get("type") == "tripleStoreCompaction"


# ---------------------------------------------------------------------------
# Failure handling
# ---------------------------------------------------------------------------

def test_compaction_raises_on_triplestore_error():
    """run_compaction propagates an exception when Fuseki returns an error."""
    _reset_mocks()
    with patch("requests.post", return_value=_error_response()):
        try:
            compact.run_compaction()
            assert False, "Expected exception not raised"
        except Exception as e:
            assert "503" in str(e)


def test_compaction_does_not_emit_loganne_on_failure():
    """Loganne is not called when compaction fails."""
    _reset_mocks()
    with patch("requests.post", return_value=_error_response()):
        try:
            compact.run_compaction()
        except Exception:
            pass
    _update_loganne_mock.assert_not_called()


def test_compaction_main_reports_failure_to_schedule_tracker():
    """When run_compaction raises, main() reports success=False with v2 fields."""
    _reset_mocks()
    with patch("requests.post", return_value=_error_response()):
        try:
            compact.main()
        except SystemExit:
            pass
    _update_schedule_tracker_mock.assert_called_once()
    kwargs = _update_schedule_tracker_mock.call_args.kwargs
    assert kwargs.get("success") is False
    assert kwargs.get("system") == "lucos_arachne"
    assert kwargs.get("job_name") == "compaction"
    assert kwargs.get("frequency") == compact.FREQUENCY_SECONDS


# ---------------------------------------------------------------------------
# Real-transport loganne test
# ---------------------------------------------------------------------------

def test_compaction_loganne_real_transport():
    """Drive the real loganne v2 client against a patched HTTP session.

    compact.py was imported with a stub loganne — this test temporarily
    replaces compact.updateLoganne with the real function, then patches
    loganne.session.post to capture the HTTP payload without making a real
    network call.

    Because the v2 client validates `level` before any network call (raising
    ValueError for unknown values), this test would fail if `level` were
    dropped from compact.py or set to an invalid value.
    """
    import loganne as _real_loganne

    captured = []

    def _fake_loganne_post(url, **kwargs):
        captured.append({"url": url, "json": kwargs.get("json", {})})
        resp = MagicMock()
        resp.raise_for_status = lambda: None
        return resp

    with patch("requests.post", return_value=_ok_response()), \
         patch.object(compact, "updateLoganne", _real_loganne.updateLoganne), \
         patch.object(_real_loganne.session, "post", side_effect=_fake_loganne_post):
        compact.run_compaction()

    compaction_calls = [c for c in captured if c["json"].get("type") == "tripleStoreCompaction"]
    assert len(compaction_calls) >= 1, "Expected at least one tripleStoreCompaction loganne POST"

    payload = compaction_calls[0]["json"]
    assert payload.get("level") == "routine", (
        f"Expected level='routine' in HTTP payload, got: {payload}"
    )
    assert payload.get("humanReadable") == "TDB2 triplestore compacted"
    assert payload.get("type") == "tripleStoreCompaction"
    assert "source" in payload

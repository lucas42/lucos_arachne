"""Tests for authorised_fetch.py — origin allow-list and credential-leak prevention."""
import os
from unittest.mock import MagicMock, patch

import pytest

# Keep a stable reference to the module object so patch.object always hits the
# same __dict__ as fetch_url.__globals__, regardless of what other test files
# do to sys.modules["authorised_fetch"] during collection.
import authorised_fetch as _af_module
from authorised_fetch import fetch_url


# ---------------------------------------------------------------------------
# fetch_url — auth header allow-list behaviour
# ---------------------------------------------------------------------------

def _mock_response(content_type="text/turtle", text="<> a <> .", status=200, is_redirect=False, location=None):
    resp = MagicMock()
    resp.status_code = status
    resp.text = text
    resp.is_redirect = is_redirect
    resp.is_permanent_redirect = False
    resp.raise_for_status = MagicMock()
    resp.url = "http://placeholder/"
    resp.headers = {"Content-Type": content_type}
    if location:
        resp.headers["Location"] = location
    return resp


@pytest.fixture(autouse=True)
def set_key_env(monkeypatch):
    monkeypatch.setenv("KEY_LUCOS_EOLAS", "test-secret-key")
    monkeypatch.setenv("SYSTEM", "lucos_arachne")


def _fetch(system, url, *responses):
    """Run fetch_url against mocked responses, returning the calls it made."""
    with patch.object(_af_module, "session") as mock_session:
        mock_session.get.side_effect = list(responses)
        fetch_url(system, url)
    return mock_session.get.call_args_list


def _redirect(to, from_url="https://eolas.l42.eu/metadata/1"):
    resp = _mock_response(is_redirect=True, location=to)
    resp.url = from_url
    return resp


def _refused(system, url, *responses):
    """Assert the fetch fails, returning the URLs which were requested."""
    with patch.object(_af_module, "session") as mock_session:
        mock_session.get.side_effect = list(responses)
        with pytest.raises(ValueError):
            fetch_url(system, url)
    return [call.args[0] for call in mock_session.get.call_args_list]


class TestFetchUrlAuthHeader:

    def test_auth_sent_to_allowed_origin(self):
        calls = _fetch("lucos_eolas", "https://eolas.l42.eu/metadata/1", _mock_response())
        assert calls[0].kwargs["headers"] == {"Authorization": "Bearer test-secret-key"}
        assert calls[0].kwargs["allow_redirects"] is False

    def test_auth_sent_to_localhost_in_development(self, monkeypatch):
        monkeypatch.setenv("ENVIRONMENT", "development")
        # localhost gets rewritten to host.docker.internal by map_localhost
        calls = _fetch("lucos_eolas", "http://localhost:8032/metadata/1", _mock_response())
        assert calls[0].args[0] == "http://host.docker.internal:8032/metadata/1"
        assert calls[0].kwargs["headers"] == {"Authorization": "Bearer test-secret-key"}


class TestFetchUrlOrigins:

    @pytest.mark.parametrize("url", [
        "https://contacts.l42.eu/people/1",
        "http://eolas.l42.eu/metadata/1",
        "http://id.loc.gov/vocabulary/iso639-5/cau",
        "https://eolas.l42.eu@example.com/",
        "http://localhost:8032/metadata/1",
    ])
    def test_nothing_is_requested_from_another_origin(self, url, monkeypatch):
        monkeypatch.setenv("ENVIRONMENT", "production")
        assert _refused("lucos_eolas", url) == []

    def test_unknown_source_is_refused(self):
        assert _refused("external_system", "https://eolas.l42.eu/metadata/1") == []

    @pytest.mark.parametrize("target", [
        "http://id.loc.gov/vocabulary/iso639-5/cau",
        "https://contacts.l42.eu/people/1",
        "http://eolas.l42.eu/metadata/1",
        "//example.com/x",
    ])
    def test_redirect_off_the_list_is_not_requested(self, target, monkeypatch):
        monkeypatch.setenv("ENVIRONMENT", "production")
        start = "https://eolas.l42.eu/metadata/1"
        assert _refused("lucos_eolas", start, _redirect(target)) == [start]

    def test_second_hop_is_checked(self):
        requested = _refused(
            "lucos_eolas", "https://eolas.l42.eu/metadata/1",
            _redirect("/metadata/2"), _redirect("https://example.com/x"),
        )
        assert requested == ["https://eolas.l42.eu/metadata/1", "https://eolas.l42.eu/metadata/2"]

    def test_redirect_within_origin_keeps_auth(self):
        calls = _fetch("lucos_eolas", "https://eolas.l42.eu/metadata/1", _redirect("/metadata/2"), _mock_response())
        assert calls[1].kwargs["headers"] == {"Authorization": "Bearer test-secret-key"}

    def test_media_metadata_redirect_to_media_api(self, monkeypatch):
        monkeypatch.setenv("KEY_LUCOS_MEDIA_METADATA_API", "media-key")
        start = "https://media-metadata.l42.eu/tracks/1"
        calls = _fetch(
            "lucos_media_metadata_api", start,
            _redirect("https://media-api.l42.eu/v3/tracks/1", start), _mock_response(),
        )
        assert calls[1].args[0] == "https://media-api.l42.eu/v3/tracks/1"
        assert calls[1].kwargs["headers"] == {"Authorization": "Bearer media-key"}

    def test_redirect_loop_is_given_up_on(self):
        assert len(_refused("lucos_eolas", "https://eolas.l42.eu/metadata/1", *[_redirect("/metadata/1")] * 10)) == 6

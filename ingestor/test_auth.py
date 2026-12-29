"""Unit tests for is_authorised() and _get_valid_keys() — fail-closed: missing CLIENT_KEYS or missing/invalid Bearer token must return False."""
import os
import sys
import types

import pytest

# Stub out all non-stdlib modules server.py imports at collection time
for mod_name in ("authorised_fetch", "triplestore", "searchindex"):
	stub = types.ModuleType(mod_name)
	stub.fetch_url = None
	stub.live_systems = {}
	stub.replace_item_in_triplestore = None
	stub.delete_item_in_triplestore = None
	stub.merge_items_in_triplestore = None
	stub.compute_inferences = None
	stub.session = None  # server.py now imports session from triplestore
	stub.update_searchindex = None
	stub.refresh_linked_tracks = None
	stub.delete_doc_in_searchindex = None
	stub.update_person_docs_in_searchindex = None  # server.py now imports this from searchindex
	stub.affects_person_docs = None
	sys.modules[mod_name] = stub

os.environ.setdefault("PORT", "8080")

_stub_mod_names = list(("authorised_fetch", "triplestore", "searchindex"))
from server import _get_valid_keys, is_authorised

# Remove stubs so real modules are available for other test files in the session
for _mod_name in _stub_mod_names:
	sys.modules.pop(_mod_name, None)


@pytest.fixture(autouse=True)
def clear_client_keys():
	yield
	if "CLIENT_KEYS" in os.environ:
		del os.environ["CLIENT_KEYS"]


# _get_valid_keys tests
def test_get_valid_keys_empty_when_not_set():
	os.environ.pop("CLIENT_KEYS", None)
	assert _get_valid_keys() == set()


def test_get_valid_keys_single_pair():
	os.environ["CLIENT_KEYS"] = "lucos_loganne:production=mytoken"
	assert _get_valid_keys() == {"mytoken"}


def test_get_valid_keys_multiple_pairs():
	os.environ["CLIENT_KEYS"] = "lucos_loganne:production=tokenA;lucos_loganne:development=tokenB"
	assert _get_valid_keys() == {"tokenA", "tokenB"}


# is_authorised tests (fail-closed behaviour)
def test_no_client_keys_rejects():
	"""When CLIENT_KEYS is absent, all requests must be rejected (fail-closed)."""
	os.environ.pop("CLIENT_KEYS", None)
	assert is_authorised({}) is False


def test_valid_token_accepted():
	os.environ["CLIENT_KEYS"] = "lucos_loganne:production=mysecrettoken"
	assert is_authorised({"Authorization": "Bearer mysecrettoken"}) is True


def test_missing_header_rejected():
	os.environ["CLIENT_KEYS"] = "lucos_loganne:production=mysecrettoken"
	assert is_authorised({}) is False


def test_invalid_token_rejected():
	os.environ["CLIENT_KEYS"] = "lucos_loganne:production=mysecrettoken"
	assert is_authorised({"Authorization": "Bearer wrongtoken"}) is False


def test_no_bearer_prefix_rejected():
	os.environ["CLIENT_KEYS"] = "lucos_loganne:production=mysecrettoken"
	assert is_authorised({"Authorization": "mysecrettoken"}) is False


def test_multiple_keys_first_matches():
	os.environ["CLIENT_KEYS"] = "lucos_loganne:production=tokenA;lucos_loganne:development=tokenB"
	assert is_authorised({"Authorization": "Bearer tokenA"}) is True


def test_multiple_keys_second_matches():
	os.environ["CLIENT_KEYS"] = "lucos_loganne:production=tokenA;lucos_loganne:development=tokenB"
	assert is_authorised({"Authorization": "Bearer tokenB"}) is True


def test_multiple_keys_none_match():
	os.environ["CLIENT_KEYS"] = "lucos_loganne:production=tokenA;lucos_loganne:development=tokenB"
	assert is_authorised({"Authorization": "Bearer tokenC"}) is False


@pytest.mark.parametrize("system", ["lucos_arachne", "lucos_photos", "lucos_media_metadata_manager", "lucos_loganne_other"])
def test_other_systems_keys_rejected(system):
	os.environ["CLIENT_KEYS"] = f"lucos_loganne:production=loganne;{system}:production=othertoken"
	assert is_authorised({"Authorization": "Bearer othertoken"}) is False

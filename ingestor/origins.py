"""Which origins each source's data may come from."""
import os
import re
from urllib.parse import urlparse

# Where each webhook source's URLs live.  Not the same as live_systems, which lists bulk export URLs.
_WEBHOOK_ORIGINS = {
	"lucos_eolas": ["https://eolas.l42.eu"],
	"lucos_contacts": ["https://contacts.l42.eu"],
	"lucos_media_metadata_api": ["https://media-metadata.l42.eu"],
}

# A fetch may also use these: media-metadata redirects to media-api, and configy and photos send no webhooks.
_FETCH_ORIGINS = {
	**_WEBHOOK_ORIGINS,
	"lucos_media_metadata_api": ["https://media-metadata.l42.eu", "https://media-api.l42.eu"],
	"lucos_configy": ["https://configy.l42.eu"],
	"lucos_photos": ["https://photos.l42.eu"],
}


def _is_allowed(allowed, source, url, dev_netloc):
	try:
		parsed = urlparse(url)
	except ValueError:
		return False
	netloc = parsed.netloc.lower()
	if os.environ.get("ENVIRONMENT") == "development" and parsed.scheme == "http" and re.fullmatch(dev_netloc, netloc):
		return True
	return isinstance(source, str) and f"{parsed.scheme}://{netloc}" in allowed.get(source, [])


def is_webhook_origin(source, url):
	return _is_allowed(_WEBHOOK_ORIGINS, source, url, r"localhost:[0-9]+")


def is_fetch_origin(source, url):
	return _is_allowed(_FETCH_ORIGINS, source, url, r"(localhost|host\.docker\.internal)(:[0-9]+)?")

import os, sys, re
import requests
from origins import is_fetch_origin

session = requests.Session()
session.headers.update({
	"User-Agent": os.environ.get("SYSTEM", ""),
	"Accept": "application/rdf+xml, text/turtle, application/ld+json",
})

_MAX_REDIRECTS = 5

def fetch_url(system, url):
	def _build_auth_header(target_url: str) -> dict:
		"""Only called for URLs already checked against the source's allowed origins."""
		if not system.startswith("lucos_"):
			return {}
		key_var = f"KEY_{system.upper()}"
		key = os.environ.get(key_var)
		if not key:
			sys.exit(
				f"No {key_var} environment variable found — won't be able to authenticate against ingestion endpoint {target_url}"
			)
		return {"Authorization": f"Bearer {key}"}

	# In dev environment, where URLs can be referencing localhost, switch domain to the docker internal domain to allow requests between containers
	def map_localhost(url) -> str:
		if url.startswith("http://localhost:"):
			return url.replace("http://localhost:", "http://host.docker.internal:")
		return url

	url = map_localhost(url)
	print(f"Ingesting data from <{url}>")

	# Redirects are followed by hand, so every hop is checked before anything is sent to it
	target = url
	for _ in range(_MAX_REDIRECTS + 1):
		if not is_fetch_origin(system, target):
			raise ValueError(f"Refusing to fetch <{target}> for {system}: not one of its allowed origins")
		resp = session.get(target, headers=_build_auth_header(target), allow_redirects=False)
		if not (resp.is_redirect or resp.is_permanent_redirect):
			break
		target = map_localhost(requests.compat.urljoin(resp.url, resp.headers["Location"]))
		print(f"Following redirect to {target}")
	else:
		raise ValueError(f"Too many redirects fetching <{url}>")

	resp.raise_for_status()
	content = resp.text

	# Schema.org http → https
	content = re.sub(r"http://schema\.org/", "https://schema.org/", content)
	content_type = resp.headers.get("Content-Type", "").split(";")[0]

	# Validate content-type is RDF before returning — uploading non-RDF to Fuseki gives a
	# cryptic 400 and makes diagnosis hard. Fail fast with a clear error instead.
	RDF_CONTENT_TYPES = {"text/turtle", "application/rdf+xml", "application/ld+json", "application/n-triples"}
	if content_type not in RDF_CONTENT_TYPES:
		raise ValueError(
			f"Expected RDF content from <{url}> but got Content-Type {content_type!r}. "
			f"Check auth headers and that the endpoint supports content negotiation for RDF."
		)

	return (content, content_type)

#! /usr/local/bin/python3
import json, re, sys, os, time, traceback, threading
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, HTTPServer
from authorised_fetch import fetch_url
from origins import is_webhook_origin
from triplestore import live_systems, replace_item_in_triplestore, delete_item_in_triplestore, merge_items_in_triplestore, compute_inferences, session as triplestore_session
from searchindex import update_searchindex, refresh_linked_tracks, delete_doc_in_searchindex, update_person_docs_in_searchindex, affects_person_docs

if not os.environ.get("PORT"):
	sys.exit("\033[91mPORT not set\033[0m")
try:
	port = int(os.environ.get("PORT"))
except ValueError:
	sys.exit("\033[91mPORT isn't an integer\033[0m")

_RECONCILE_MARKER = os.path.expanduser("~/last_successful_reconcile")

_failed_ingestion_count = 0
_last_failure_at = None   # float timestamp of most recent per-item failure, or None
_counter_lock = threading.Lock()
_executor = ThreadPoolExecutor(max_workers=10)

# Set after each triplestore write, so that the inferred links get rebuilt
_inference_needed = threading.Event()
_INFERENCE_INTERVAL_SECONDS = 300

_URI_FIELDS = ("url", "sourceUri", "targetUri")
# These are interpolated into SPARQL Update strings, so nothing which could close an <IRI> is allowed
_URI_PATTERN = re.compile(r'https?://[^\s<>"{}|^`\\\x00-\x1f\x7f-\x9f]+', re.IGNORECASE)


def _is_valid_uri(value):
	return isinstance(value, str) and _URI_PATTERN.fullmatch(value) is not None


def _increment_failure():
	global _failed_ingestion_count, _last_failure_at
	with _counter_lock:
		_failed_ingestion_count += 1
		_last_failure_at = time.time()


def _run_pending_inference():
	"""Wait for a triplestore write, rebuild the inferred links, then pause so that a burst shares one rebuild."""
	_inference_needed.wait()
	# Cleared before the rebuild, so that a write during it causes another one
	_inference_needed.clear()
	try:
		compute_inferences()
	except Exception:
		traceback.print_exc()
		_inference_needed.set()
	time.sleep(_INFERENCE_INTERVAL_SECONDS)


def _inference_loop():
	while True:
		_run_pending_inference()


def _update_person_docs_if_affected(affected_before, uris):
	"""Rebuild the merged Person docs, if any of uris was or now is part of one."""
	if affected_before or affects_person_docs(triplestore_session, uris):
		update_person_docs_in_searchindex(triplestore_session, live_systems.get("lucos_contacts", ""))


def _process_event(event):
	"""Process a validated webhook event. Runs in a thread pool worker."""
	try:
		event_type = event["type"]
		if event_type.endswith("Created") or event_type.endswith("Added") or event_type.endswith("Updated") or event_type.endswith("Linked") or event_type.endswith("Unlinked"):
			(content, content_type) = fetch_url(event["source"], event["url"])
			# Checked before and after, as an unlinked artist only shows as linked beforehand
			person_affected = affects_person_docs(triplestore_session, [event["url"]])
			replace_item_in_triplestore(event["url"], live_systems[event["source"]], content, content_type)
			_inference_needed.set()
			update_searchindex(triplestore_session, event["source"], content, content_type)
			refresh_linked_tracks(triplestore_session, event["url"], live_systems["lucos_media_metadata_api"])
			_update_person_docs_if_affected(person_affected, [event["url"]])
		elif event_type.endswith("Deleted"):
			person_affected = affects_person_docs(triplestore_session, [event["url"]])
			delete_item_in_triplestore(event["url"], live_systems[event["source"]])
			_inference_needed.set()
			delete_doc_in_searchindex(event["source"], event["url"])
			_update_person_docs_if_affected(person_affected, [event["url"]])
		elif event_type.endswith("Merged"):
			uris = [event["sourceUri"], event["targetUri"]]
			person_affected = affects_person_docs(triplestore_session, uris)
			merge_items_in_triplestore(event["sourceUri"], event["targetUri"], live_systems[event["source"]])
			_inference_needed.set()
			delete_doc_in_searchindex(event["source"], event["sourceUri"])
			(content, content_type) = fetch_url(event["source"], event["targetUri"])
			replace_item_in_triplestore(event["targetUri"], live_systems[event["source"]], content, content_type)
			_inference_needed.set()
			update_searchindex(triplestore_session, event["source"], content, content_type)
			refresh_linked_tracks(triplestore_session, event["targetUri"], live_systems["lucos_media_metadata_api"])
			_update_person_docs_if_affected(person_affected, uris)
	except Exception:
		traceback.print_exc()
		_increment_failure()


def _get_valid_keys():
	"""Return lucos_loganne's tokens from CLIENT_KEYS (semicolon-separated "system:environment=token" pairs)."""
	pairs = [pair.split("=", 1) for pair in os.environ.get("CLIENT_KEYS", "").split(";") if "=" in pair]
	return {token for name, token in pairs if name.split(":")[0] == "lucos_loganne"}

def is_authorised(headers):
	"""Return True if the request has a valid Bearer token. Fails closed when CLIENT_KEYS has no key for lucos_loganne."""
	valid_keys = _get_valid_keys()
	if not valid_keys:
		return False
	auth_header = headers.get("Authorization", "")
	if not auth_header.startswith("Bearer "):
		return False
	token = auth_header[len("Bearer "):]
	return token in valid_keys

class WebhookHandler(BaseHTTPRequestHandler):
	def do_GET(self):
		if self.path == "/_info":
			self.infoController()
		else:
			self.send_error(404, "Page Not Found")
		self.wfile.flush()
		self.connection.close()

	def do_POST(self):
		self.post_data = self.rfile.read(int(self.headers['Content-Length']))
		if (self.path.startswith("/webhook")):
			self.webhookController()
		else:
			self.send_error(404, "Page Not Found")
		self.wfile.flush()
		self.connection.close()

	def infoController(self):
		# Read the reconcile-marker mtime. A missing file (fresh container, before
		# the first successful reconcile) is treated as epoch 0 so that a pre-first-
		# reconcile failure reads red rather than green-by-absence.
		try:
			last_reconcile_mtime = os.path.getmtime(_RECONCILE_MARKER)
		except OSError:
			last_reconcile_mtime = 0

		with _counter_lock:
			last_failure = _last_failure_at
			count = _failed_ingestion_count

		# ok:false iff a per-item failure occurred after the last successful full
		# reconcile. Clears automatically when the daily reconcile completes.
		ingest_check_ok = last_failure is None or last_failure <= last_reconcile_mtime

		body = json.dumps({
			"system": os.environ.get("SYSTEM", "lucos_arachne_ingestor"),
			"checks": {
				"failed_item_ingest": {
					"ok": ingest_check_ok,
					"techDetail": (
						"ok:false if a per-item webhook ingest has failed since the last successful full reconcile. "
						"Clears automatically once the daily reconcile completes (≤24h). "
						"Green after reconcile means data healed, not bug fixed — the latent bug may still be live."
					),
					"failThreshold": 1,
				},
			},
			"metrics": {
				"failed_ingestion_count": {
					"value": count,
					"techDetail": "Number of webhook events that failed to ingest since the last restart",
				}
			},
			"ci": {"circle": "gh/lucas42/lucos_arachne"},
		}).encode("utf-8")
		self.send_response(200, "OK")
		self.send_header("Content-Type", "application/json")
		self.end_headers()
		self.wfile.write(body)

	def webhookController(self):
		if not is_authorised(self.headers):
			self.send_response(401, "Unauthorized")
			self.send_header("Content-type", "text/plain")
			self.send_header("WWW-Authenticate", "Bearer")
			self.end_headers()
			self.wfile.write(b"Invalid API Key")
			return
		try:
			event = json.loads(self.post_data)
		except json.decoder.JSONDecodeError as error:
			self.send_error(400, "Invalid json", str(error))
			return
		event_type = event.get("type", "")
		if not any(event_type.endswith(suffix) for suffix in ("Created", "Added", "Updated", "Linked", "Unlinked", "Deleted", "Merged")):
			self.send_error(404, "Webhook type Not Found")
			return
		# lucos_media_metadata_api's albumDeleted and artistDeleted have no url.  Set it before the checks below apply.
		entity = event.get("album", event.get("artist"))
		if event_type.endswith("Deleted") and "url" not in event and isinstance(entity, dict) and "uri" in entity:
			event["url"] = entity["uri"]
		for field in _URI_FIELDS:
			if field in event and not _is_valid_uri(event[field]):
				print(f"Rejecting {event_type} webhook with invalid {field}: {event[field]!r}")
				self.send_error(400, f"Invalid {field}")
				return
			if field in event and not is_webhook_origin(event.get("source"), event[field]):
				print(f"Rejecting {event_type} webhook from {event.get('source')!r}: unexpected origin for {field}: {event[field]!r}")
				self.send_error(400, f"Unexpected origin for {field}")
				return
		_executor.submit(_process_event, event)
		self.send_response(202, "Accepted")
		self.send_header("Content-type", "text/plain")
		self.end_headers()
		self.wfile.write(b"Accepted")

if __name__ == "__main__":
	if not _get_valid_keys():
		print("\033[93mWARNING: CLIENT_KEYS has no key for lucos_loganne — all webhook requests will be rejected (fail-closed)\033[0m", file=sys.stderr)
	threading.Thread(target=_inference_loop, daemon=True).start()
	server = HTTPServer(('', port), WebhookHandler)
	print("Server started on port %s" % (port))
	server.serve_forever()

import fcntl
import hashlib
import os, sys
import requests
from rdflib import BNode, Graph, Literal, URIRef
from skolemise import skolemise_graph
from iris import UNSAFE_IRI_PATTERN, binding_iri

KEY_LUCOS_ARACHNE = os.environ.get("KEY_LUCOS_ARACHNE")

if not KEY_LUCOS_ARACHNE:
	sys.exit("No KEY_LUCOS_ARACHNE environment variable found — won't be able to authenticate against triplestore endpoint")

# Live lucos systems: name → fetch URL (also used as graph URI in the triplestore)
live_systems = {
	"lucos_eolas": "https://eolas.l42.eu/metadata/all/data/",
	"lucos_contacts": "https://contacts.l42.eu/people/all",
	"lucos_media_metadata_api": "https://media-api.l42.eu/v2/export",
	"lucos_configy": "https://configy.l42.eu/all",
	"lucos_photos": "https://photos.l42.eu/people/profile-pictures",
}

# 3rd party ontologies: name → (graph_uri, local_filename, content_type)
# Files are cached in ingestor/ontologies/ to avoid relying on external URLs being available.
# (FOAF stopped working Nov 2025, MADS returned 403 Dec 2025, W3C Time had connection resets Mar 2026)
ONTOLOGIES_DIR = os.path.join(os.path.dirname(__file__), "ontologies")
ontology_cache = {
	"foaf": ("https://www.w3.org/archive/xmlns.com/foaf/0.1/ontology", "foaf.rdf", "application/rdf+xml"),
	"time": ("https://www.w3.org/2006/time", "time.ttl", "text/turtle"),
	"dbpedia_meanOfTransportation": ("https://dbpedia.org/ontology/MeanOfTransportation", "dbpedia_meanOfTransportation.ttl", "text/turtle"),
	"skos": ("http://www.w3.org/2004/02/skos/core", "skos.rdf", "application/rdf+xml"),
	"owl": ("https://www.w3.org/2002/07/owl", "owl.ttl", "text/turtle"),
	"dc": ("http://purl.org/dc/terms/", "dc.ttl", "text/turtle"),
	"dcam": ("http://purl.org/dc/dcam/", "dcam.ttl", "text/turtle"),
	"rdf": ("http://www.w3.org/1999/02/22-rdf-syntax-ns", "rdf.ttl", "text/turtle"),
	"rdfs": ("http://www.w3.org/2000/01/rdf-schema", "rdfs.ttl", "text/turtle"),
	"loc_iso639-5": ("http://id.loc.gov/vocabulary/iso639-5/iso639-5_Language", "loc_iso639-5.rdf", "application/rdf+xml"),
	"loc_mads": ("https://id.loc.gov/ontologies/madsrdf/v1.rdf", "loc_mads.rdf", "application/rdf+xml"),
	"music_ontology": ("http://purl.org/ontology/mo/", "musicontology.n3", "text/turtle"),
}

session = requests.Session()
session.auth = ("lucos_arachne", KEY_LUCOS_ARACHNE)
session.headers.update({"User-Agent": "lucos_arachne_ingestor"})

def add_triples(graph_uri, content, content_type):
	print(f"Uploading to graph <{graph_uri}> with content-type {content_type!r} ({len(content)} bytes)")
	upload_resp = session.post(
		"http://triplestore:3030/raw_arachne/data",
		params={"graph": graph_uri},
		headers={"Content-Type": content_type},
		data=content.encode("utf-8"),
	)
	if not upload_resp.ok:
		print(f"Triplestore upload failed ({upload_resp.status_code}): {upload_resp.text[:500]}")
	upload_resp.raise_for_status()
	try:
		json_resp = upload_resp.json()
		if "tripleCount" in json_resp:
			print(f"Uploaded {json_resp['tripleCount']} triples to graph <{graph_uri}>")
		else:
			print(f"Upload complete for graph <{graph_uri}>, but no tripleCount in response")
	except ValueError:
		print(f"Upload complete for graph <{graph_uri}>, but response was not JSON")

def replace_graph_in_triplestore(graph_uri, content, content_type):
	# Drop entire graph
	drop_resp = session.post(
		"http://triplestore:3030/raw_arachne/update",
		headers={"Content-Type": "application/sparql-update"},
		data=f"DROP GRAPH <{graph_uri}>",
	)
	drop_resp.raise_for_status()
	add_triples(graph_uri, content, content_type)

# Drop triples where the given item is the subject
def delete_item_in_triplestore(item_uri, graph_uri):
	drop_resp = session.post(
		"http://triplestore:3030/raw_arachne/update",
		headers={"Content-Type": "application/sparql-update"},
		data=f"DELETE WHERE {{ GRAPH <{graph_uri}> {{ <{item_uri}> ?p ?o }} }}",
	)
	drop_resp.raise_for_status()


def replace_item_in_triplestore(item_uri, graph_uri, content, content_type):
	delete_item_in_triplestore(item_uri, graph_uri)
	add_triples(graph_uri, content, content_type)


def merge_items_in_triplestore(source_uri, target_uri, graph_uri):
	"""Move subject-position triples from source_uri to target_uri within graph_uri,
	delete source_uri, and repoint any object-position references across all graphs."""
	update_resp = session.post(
		"http://triplestore:3030/raw_arachne/update",
		headers={"Content-Type": "application/sparql-update"},
		data=(
			# Move subject-position triples to target within the source's graph
			f"INSERT {{ GRAPH <{graph_uri}> {{ <{target_uri}> ?p ?o }} }}\n"
			f"WHERE {{ GRAPH <{graph_uri}> {{ <{source_uri}> ?p ?o }} }} ;\n"
			# Delete source's subject-position triples
			f"DELETE WHERE {{ GRAPH <{graph_uri}> {{ <{source_uri}> ?p ?o }} }} ;\n"
			# Repoint object-position references across all named graphs
			f"INSERT {{ GRAPH ?g {{ ?s ?p <{target_uri}> }} }}\n"
			f"WHERE {{ GRAPH ?g {{ ?s ?p <{source_uri}> }} }} ;\n"
			# Delete old object-position references
			f"DELETE WHERE {{ GRAPH ?g {{ ?s ?p <{source_uri}> }} }}"
		),
	)
	update_resp.raise_for_status()


INFERRED_GRAPH = "urn:lucos:inferred"
METADATA_GRAPH = "urn:lucos:ingestor-metadata"
LAST_PAYLOAD_HASH_PRED = "urn:lucos:ingestor:lastPayloadHash"
OWL_TRANSITIVE = "http://www.w3.org/2002/07/owl#TransitiveProperty"
OWL_INVERSE_OF  = "http://www.w3.org/2002/07/owl#inverseOf"
OWL_SYMMETRIC   = "http://www.w3.org/2002/07/owl#SymmetricProperty"
OWL_SAME_AS     = "http://www.w3.org/2002/07/owl#sameAs"

def get_source_hash(graph_uri):
	"""Return the stored SHA-256 hash for graph_uri, or None if not recorded."""
	resp = session.post(
		"http://triplestore:3030/raw_arachne/sparql",
		headers={"Accept": "application/json"},
		data={"query": (
			f"SELECT ?hash WHERE {{"
			f" GRAPH <{METADATA_GRAPH}> {{"
			f" <{graph_uri}> <{LAST_PAYLOAD_HASH_PRED}> ?hash"
			f" }} }}"
		)},
	)
	resp.raise_for_status()
	bindings = resp.json()["results"]["bindings"]
	return bindings[0]["hash"]["value"] if bindings else None


def set_source_hash(graph_uri, hash_str):
	"""Write (or replace) the hash for graph_uri in the metadata graph."""
	resp = session.post(
		"http://triplestore:3030/raw_arachne/update",
		headers={"Content-Type": "application/sparql-update"},
		data=(
			f'DELETE WHERE {{'
			f' GRAPH <{METADATA_GRAPH}> {{'
			f' <{graph_uri}> <{LAST_PAYLOAD_HASH_PRED}> ?old'
			f' }} }} ;\n'
			f'INSERT DATA {{'
			f' GRAPH <{METADATA_GRAPH}> {{'
			f' <{graph_uri}> <{LAST_PAYLOAD_HASH_PRED}> "{hash_str}"'
			f' }} }}'
		),
	)
	resp.raise_for_status()


def _sparql_pairs(prop):
	"""Return a set of (subject, object) pairs for prop, excluding the inferred graph."""
	resp = session.post(
		"http://triplestore:3030/raw_arachne/sparql",
		headers={"Accept": "application/json"},
		data={"query": f"SELECT DISTINCT ?s ?o WHERE {{ GRAPH ?g {{ ?s <{prop}> ?o }} FILTER(?g != <{INFERRED_GRAPH}>) }}"},
	)
	resp.raise_for_status()
	return _pairs_from(resp.json()["results"]["bindings"])

def _pairs_from(bindings):
	"""(subject, object) pairs from SPARQL results, leaving out literals and unsafe IRIs.

	Blank nodes are kept, marked "_:", so closures can pass through them.
	"""
	pairs = set()
	for b in bindings:
		s, o = ("_:" + t["value"] if t["type"] == "bnode" else binding_iri(t) for t in (b["s"], b["o"]))
		if s is not None and o is not None:
			pairs.add((s, o))
	return pairs

def _iris(bindings, name):
	return [iri for iri in (binding_iri(b[name]) for b in bindings) if iri is not None]

def _add_inferred(lines, s, p, o):
	# A blank node's label means nothing outside the query which returned it
	if not (s.startswith("_:") or o.startswith("_:")):
		lines.append(f"<{s}> <{p}> <{o}> .")

_INFERENCE_LOCK_FILE = os.path.expanduser("~/inference.lock")

def compute_inferences():
	"""
	Runs _compute_inferences() while holding a file lock, so only one rebuild runs at a
	time.  The full ingest and the webhook server are separate processes.  Overlapping
	rebuilds could leave the wrong links next to a hash which says they're right.
	"""
	with open(_INFERENCE_LOCK_FILE, "a") as lock_file:
		fcntl.flock(lock_file, fcntl.LOCK_EX)
		return _compute_inferences()

def _compute_inferences():
	"""
	Computes inferred triples for owl:TransitiveProperty and owl:inverseOf declarations
	found in the triplestore, then writes them all to urn:lucos:inferred in a single
	operation.  Direct triples stay in their source named graphs; the union default graph
	on the arachne endpoint combines both.
	"""
	inferred_lines = []

	# ── Transitive closures ──────────────────────────────────────────────────
	resp = session.post(
		"http://triplestore:3030/raw_arachne/sparql",
		headers={"Accept": "application/json"},
		data={"query": f"SELECT DISTINCT ?p WHERE {{ GRAPH ?g {{ ?p a <{OWL_TRANSITIVE}> }} }}"},
	)
	resp.raise_for_status()
	transitive_props = _iris(resp.json()["results"]["bindings"], "p")

	if transitive_props:
		print(f"Transitive properties ({len(transitive_props)}): {', '.join('<' + p + '>' for p in transitive_props)}")
		for prop in transitive_props:
			direct_pairs = _sparql_pairs(prop)
			# Build adjacency map: node → set of direct successors
			direct = {}
			for s, o in direct_pairs:
				direct.setdefault(s, set()).add(o)

			inferred_for_prop = []
			for start in direct:
				visited = set()
				queue = list(direct[start])
				while queue:
					node = queue.pop(0)
					if node in visited:
						continue
					visited.add(node)
					if (start, node) not in direct_pairs:
						inferred_for_prop.append((start, node))
					for next_node in direct.get(node, []):
						if next_node not in visited:
							queue.append(next_node)

			print(f"  <{prop}>: {len(direct_pairs)} direct → {len(inferred_for_prop)} inferred")
			for s, o in inferred_for_prop:
				_add_inferred(inferred_lines, s, prop, o)
	else:
		print("No owl:TransitiveProperty properties found")

	# ── Inverse properties ───────────────────────────────────────────────────
	resp = session.post(
		"http://triplestore:3030/raw_arachne/sparql",
		headers={"Accept": "application/json"},
		data={"query": f"SELECT DISTINCT ?p1 ?p2 WHERE {{ GRAPH ?g {{ ?p1 <{OWL_INVERSE_OF}> ?p2 }} FILTER(?g != <{INFERRED_GRAPH}>) }}"},
	)
	resp.raise_for_status()

	# owl:inverseOf is symmetric — deduplicate (P1,P2) / (P2,P1) into a single canonical pair
	seen = set()
	inverse_pairs = []
	for b in resp.json()["results"]["bindings"]:
		p1, p2 = binding_iri(b["p1"]), binding_iri(b["p2"])
		if p1 is None or p2 is None:
			continue
		canonical = tuple(sorted([p1, p2]))
		if canonical not in seen:
			seen.add(canonical)
			inverse_pairs.append((p1, p2))

	if inverse_pairs:
		print(f"Inverse property pairs ({len(inverse_pairs)}): {', '.join(f'<{a}>/<{b}>' for a, b in inverse_pairs)}")
		for p1, p2 in inverse_pairs:
			pairs_p1 = _sparql_pairs(p1)
			pairs_p2 = _sparql_pairs(p2)
			# Generate P2 inverses for P1 data, and P1 inverses for P2 data
			for src_pairs, src_prop, dst_prop, dst_pairs in [
				(pairs_p1, p1, p2, pairs_p2),
				(pairs_p2, p2, p1, pairs_p1),
			]:
				inferred_for_dir = [(o, s) for s, o in src_pairs if (o, s) not in dst_pairs]
				print(f"  <{src_prop}> → <{dst_prop}>: {len(src_pairs)} direct → {len(inferred_for_dir)} inferred inverses")
				for s, o in inferred_for_dir:
					_add_inferred(inferred_lines, s, dst_prop, o)
	else:
		print("No owl:inverseOf pairs found")

	# ── Symmetric properties ──────────────────────────────────────────────────
	resp = session.post(
		"http://triplestore:3030/raw_arachne/sparql",
		headers={"Accept": "application/json"},
		data={"query": f"SELECT DISTINCT ?p WHERE {{ GRAPH ?g {{ ?p a <{OWL_SYMMETRIC}> }} }}"},
	)
	resp.raise_for_status()
	symmetric_props = _iris(resp.json()["results"]["bindings"], "p")

	# owl:sameAs is symmetric by the OWL 2 RDF-Based Semantics spec; the cached
	# W3C ontology file only declares it as rdf:Property, not owl:SymmetricProperty,
	# so we always add it here — mirroring how compute_inferences() already
	# hard-codes the meaning of TransitiveProperty and inverseOf in Python.
	if OWL_SAME_AS not in symmetric_props:
		symmetric_props.append(OWL_SAME_AS)

	print(f"Symmetric properties ({len(symmetric_props)}): {', '.join('<' + p + '>' for p in symmetric_props)}")
	for prop in symmetric_props:
		# FILTER(!isLiteral(?o)) — literals cannot appear as RDF subjects, so
		# materialising the reverse of a literal-object triple is a no-op.
		resp = session.post(
			"http://triplestore:3030/raw_arachne/sparql",
			headers={"Accept": "application/json"},
			data={"query": (
				f"SELECT DISTINCT ?s ?o WHERE {{"
				f" GRAPH ?g {{ ?s <{prop}> ?o }}"
				f" FILTER(?g != <{INFERRED_GRAPH}>)"
				f" FILTER(!isLiteral(?o))"
				f" }}"
			)},
		)
		resp.raise_for_status()
		direct_pairs = _pairs_from(resp.json()["results"]["bindings"])
		inferred_for_prop = [(o, s) for s, o in direct_pairs if (o, s) not in direct_pairs]
		print(f"  <{prop}>: {len(direct_pairs)} direct → {len(inferred_for_prop)} inferred reverse(s)")
		for s, o in inferred_for_prop:
			_add_inferred(inferred_lines, s, prop, o)

	# ── Write inferred graph ─────────────────────────────────────────────────
	inferred_lines.sort()  # Deterministic ordering for stable hashing
	turtle_content = "\n".join(inferred_lines)
	content_hash = "sha256:" + hashlib.sha256(turtle_content.encode("utf-8")).hexdigest()

	# Approach 2: skip the triplestore round-trip entirely if the content hash
	# is unchanged from the last run.  When the same sources produce the same
	# inferred set (by far the common case after the first ingest), this avoids
	# a CONSTRUCT query AND all write traffic.
	stored_hash = get_source_hash(INFERRED_GRAPH)
	if stored_hash == content_hash:
		print(f"Inferred graph content hash unchanged ({content_hash}) — skipping writes")
		return False

	# Approach 1: diff-based update.  diff_graph_in_triplestore fetches the
	# current graph and returns only the minimal INSERT/DELETE fragment, or
	# None if the triples are already identical (e.g. the hash changed due to
	# serialisation order but the actual triple set is the same).
	print(f"Computing diff for {len(inferred_lines)} inferred triple{'s' if len(inferred_lines) != 1 else ''} against <{INFERRED_GRAPH}>")
	fragment = diff_graph_in_triplestore(INFERRED_GRAPH, turtle_content, "text/turtle")
	if fragment:
		execute_sparql_update(fragment)
		print(f"Inferred graph updated via diff")
	else:
		print(f"Inferred graph diff is empty — no triplestore writes needed")
	set_source_hash(INFERRED_GRAPH, content_hash)
	return fragment is not None


def _content_type_to_rdflib_format(content_type: str) -> str:
	"""Map an HTTP content-type value to the corresponding rdflib format name."""
	ct = content_type.split(";")[0].strip().lower()
	mapping = {
		"application/rdf+xml": "xml",
		"text/turtle": "turtle",
		"application/n-triples": "nt",
		"text/n3": "n3",
		"application/n-quads": "nquads",
	}
	return mapping.get(ct, "turtle")


def execute_sparql_update(sparql_update: str):
	"""Execute a SPARQL Update string against the raw_arachne dataset."""
	resp = session.post(
		"http://triplestore:3030/raw_arachne/update",
		headers={"Content-Type": "application/sparql-update"},
		data=sparql_update,
	)
	resp.raise_for_status()


class UnsafeIRIError(ValueError):
	pass


def check_iris(graph: Graph):
	"""Raise UnsafeIRIError if any IRI in the graph, including a literal's datatype, isn't safe to write into SPARQL."""
	for triple in graph:
		for term in triple:
			iri = term.datatype if isinstance(term, Literal) else term
			if isinstance(iri, URIRef) and UNSAFE_IRI_PATTERN.search(iri):
				raise UnsafeIRIError(f"Unsafe IRI {str(iri)!r}")


def serialise_for_update(graph: Graph) -> str:
	"""Serialise a graph to N-Triples for use in a SPARQL Update.  rdflib doesn't check datatype IRIs itself."""
	check_iris(graph)
	return graph.serialize(format="nt")


def diff_graph_in_triplestore(graph_uri: str, new_content: str, content_type: str) -> str | None:
	"""
	Compute a SPARQL Update fragment to bring the named graph at *graph_uri* from
	its current triplestore state to the state described by *new_content*.

	Steps:
	1. Parse *new_content* as an RDF graph using rdflib.
	2. Skolemise blank nodes in the incoming graph.
	3. Fetch the current graph from the triplestore via a CONSTRUCT query.
	4. Compute ``to_insert = new − old`` and ``to_delete = old − new`` as set
	   differences.
	5. Build and return a SPARQL Update fragment, or ``None`` if there are no
	   changes.

	Migration case: if the current triplestore graph still contains blank nodes
	(i.e. the graph was written before Skolemisation was introduced), the function
	returns a ``DELETE WHERE { … } ; INSERT DATA { … }`` fragment that purges the
	blank nodes and replaces them with the Skolemised content in a single atomic
	transaction.

	Raises UnsafeIRIError if *new_content* contains an unsafe IRI.  If the stored
	graph can't be read or contains one, the fragment replaces the whole graph.
	"""
	# 1 + 2. Parse incoming content and Skolemise
	rdflib_format = _content_type_to_rdflib_format(content_type)
	new_graph = Graph()
	new_graph.parse(data=new_content, format=rdflib_format)
	new_graph = skolemise_graph(new_graph)
	check_iris(new_graph)

	# 3. Fetch current graph from the triplestore
	construct_resp = session.post(
		"http://triplestore:3030/raw_arachne/sparql",
		headers={"Accept": "application/n-triples"},
		data={"query": f"CONSTRUCT {{ ?s ?p ?o }} WHERE {{ GRAPH <{graph_uri}> {{ ?s ?p ?o }} }}"},
	)
	construct_resp.raise_for_status()

	old_graph = Graph()
	raw_nt = construct_resp.text.strip()
	poisoned = None
	try:
		if raw_nt:
			old_graph.parse(data=raw_nt, format="nt")
		check_iris(old_graph)
	except Exception as e:
		poisoned = e
		print(f"ERROR: stored graph <{graph_uri}> isn't safe to diff, replacing it: {e}", flush=True)

	# Migration case: if the old graph contains blank nodes, we cannot use
	# DELETE DATA (SPARQL forbids blank nodes there).  Use DELETE WHERE to wipe
	# all triples and re-insert the Skolemised content atomically.
	old_has_bnodes = any(
		isinstance(s, BNode) or isinstance(o, BNode) for s, _, o in old_graph
	)
	if old_has_bnodes or poisoned:
		if not poisoned:
			print(
				f"Graph <{graph_uri}> contains blank nodes — migrating to Skolem URIs "
				f"({len(old_graph)} triples old → {len(new_graph)} triples new)"
			)
		parts = [f"DELETE WHERE {{ GRAPH <{graph_uri}> {{ ?s ?p ?o }} }}"]
		if new_graph:
			new_nt = serialise_for_update(new_graph)
			parts.append(f"INSERT DATA {{\n  GRAPH <{graph_uri}> {{\n{new_nt}  }}\n}}")
		return " ;\n".join(parts)

	# 4. Compute diff
	new_triples = set(new_graph)
	old_triples = set(old_graph)
	to_insert = new_triples - old_triples
	to_delete = old_triples - new_triples

	if not to_insert and not to_delete:
		print(f"Graph <{graph_uri}>: diff empty — no triplestore writes needed")
		return None

	print(
		f"Graph <{graph_uri}>: diff has {len(to_insert)} insert(s), "
		f"{len(to_delete)} delete(s)"
	)

	# 5. Build SPARQL Update fragment
	parts = []
	if to_insert:
		insert_graph = Graph()
		for triple in to_insert:
			insert_graph.add(triple)
		insert_nt = serialise_for_update(insert_graph)
		parts.append(f"INSERT DATA {{\n  GRAPH <{graph_uri}> {{\n{insert_nt}  }}\n}}")

	if to_delete:
		delete_graph = Graph()
		for triple in to_delete:
			delete_graph.add(triple)
		delete_nt = serialise_for_update(delete_graph)
		parts.append(f"DELETE DATA {{\n  GRAPH <{graph_uri}> {{\n{delete_nt}  }}\n}}")

	return " ;\n".join(parts)


# Cleans up any graphs in the triplestore which aren't in the list provided
def cleanup_triplestore(graph_uris):
	resp = session.post(
		"http://triplestore:3030/raw_arachne/sparql",
		headers={"Accept": "application/json"},
		data={"query": "SELECT * WHERE {GRAPH ?graph{}}"},
	)
	resp.raise_for_status()
	graphlist = resp.json()
	for binding in graphlist['results']['bindings']:
		graph_uri = binding['graph']['value']
		if graph_uri not in graph_uris:
			print(f"Deleting unknown graph <{graph_uri}>")
			session.post(
				"http://triplestore:3030/raw_arachne/update",
				data={"update": f"DROP GRAPH <{graph_uri}>"},
			)

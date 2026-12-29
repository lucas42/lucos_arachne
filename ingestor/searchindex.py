import json, os, sys, re, threading
from rdflib import Graph, Namespace, RDF, RDFS, FOAF, SKOS, DC, Literal, URIRef
from iris import UNSAFE_IRI_PATTERN, binding_iri
from rdflib.namespace import DCTERMS, OWL
import typesense
import urllib.parse

# Namespace not included in rdflib
MO = Namespace("http://purl.org/ontology/mo/")
LOC_NS = Namespace("http://www.loc.gov/mads/rdf/v1#")
EOLAS_NS = Namespace(f"https://eolas.l42.eu/ontology/")
MMM = Namespace("https://media-api.l42.eu/ontology#")
SDO = Namespace("https://schema.org/")

# --- Person-merge constants ---
# URI strings (used in SPARQL queries and dict keys)
FOAF_PERSON = str(FOAF.Person)              # http://xmlns.com/foaf/0.1/Person
OWL_SAME_AS = str(OWL.sameAs)              # http://www.w3.org/2002/07/owl#sameAs
PREFERRED_IDENTIFIER = f"{EOLAS_NS}preferredIdentifier"
EOLAS_HAS_CATEGORY = f"{EOLAS_NS}hasCategory"
MO_MUSIC_ARTIST = str(MO.MusicArtist)      # http://purl.org/ontology/mo/MusicArtist
# Triplestore SPARQL endpoint (raw_arachne supports GRAPH-clause queries across all named graphs)
TRIPLESTORE_SPARQL_URL = "http://triplestore:3030/raw_arachne/sparql"

# Fields of a track document which hold the names of linked items
_LINKED_FIELDS = {
	"artist": FOAF.maker,
	"album": MMM.onAlbum,
	"composer": MO.composer,
	"producer": MO.producer,
	"offence": MMM.trigger,
	"soundtrack": MMM.soundtrack,
	"provenance": DCTERMS.source,
}
_NAME_BATCH_SIZE = 500

# An artist and its track can arrive together on different threads.  Both are in
# the triplestore before either takes this, so whichever goes second sees both.
_index_lock = threading.Lock()

# Namespace prefixes whose types are OWL/RDFS infrastructure, not domain content.
# Any rdf:type whose URI starts with one of these is a meta-type and should not
# be indexed in the search index.  This replaces the old explicit IGNORE_TYPES
# denylist, which was incomplete and required a code change each time a new OWL
# property characteristic was used by a source.
META_NAMESPACES = (
	"http://www.w3.org/2002/07/owl#",
	"http://www.w3.org/2000/01/rdf-schema#",
	"http://www.w3.org/1999/02/22-rdf-syntax-ns#",
	"http://www.w3.org/2004/02/skos/core#",
)

def is_meta_type(uri: str) -> bool:
	"""Return True if the given type URI should be excluded from search indexing."""
	return uri.startswith(META_NAMESPACES) or uri in (
		"https://eolas.l42.eu/ontology/Category",
		"https://eolas.l42.eu/ontology/LanguageFamily",  # ontological meta-class, not a domain content type
	)

KEY_LUCOS_ARACHNE = os.environ.get("KEY_LUCOS_ARACHNE")

if not KEY_LUCOS_ARACHNE:
	sys.exit(
		"No KEY_LUCOS_ARACHNE environment variable found — won't be able to authenticate against search index"
	)

def get_label(graph, uri):
	# Check skos:prefLabel in local graph
	for label in graph.objects(uri, SKOS.prefLabel):
		if label.language is None or label.language == 'en':
			return str(label)

	# Check rdfs:label in local graph
	for label in graph.objects(uri, RDFS.label):
		if label.language is None or label.language == 'en':
			return str(label)

	raise ValueError(
		f"Source RDF does not include a label for <{uri}>. "
		f"The source's RDF export must include type metadata (skos:prefLabel and eolas:hasCategory) "
		f"for every domain rdf:type it emits. "
		f"(OWL/RDFS infrastructure types are excluded — see is_meta_type().) "
		f"See lucas42/lucos_arachne#371."
	)

def get_category(graph, type):
	# Check local graph first
	for category in graph.objects(type, EOLAS_NS.hasCategory):
		return get_label(graph, category)

	raise ValueError(
		f"Source RDF does not include an eolas:hasCategory mapping for type <{type}>. "
		f"The source's RDF export must include type metadata (skos:prefLabel and eolas:hasCategory) "
		f"for every domain rdf:type it emits. "
		f"(OWL/RDFS infrastructure types are excluded — see is_meta_type().) "
		f"See lucas42/lucos_arachne#371."
	)

def _collect_subclass_labels(graph: Graph, start_uri) -> list:
	"""
	BFS-walk rdfs:subClassOf from start_uri in the local graph, collecting the
	prefLabel of each ancestor class (excluding meta-types). Returns a
	deduplicated list of labels in BFS order. Raises ValueError (via get_label)
	if any ancestor class lacks a prefLabel in the local graph.
	"""
	labels = []
	seen = set()
	queue = list(graph.objects(start_uri, RDFS.subClassOf))
	while queue:
		ancestor = queue.pop(0)
		uri_str = str(ancestor)
		if is_meta_type(uri_str) or uri_str in seen:
			continue
		seen.add(uri_str)
		label = get_label(graph, ancestor)
		if label not in labels:
			labels.append(label)
		queue.extend(graph.objects(ancestor, RDFS.subClassOf))
	return labels


def lookup_names(session, uris):
	"""Return {uri: name} for those of the given URIs which have a name in the triplestore."""
	names = {}
	safe_uris = sorted(uri for uri in uris if not UNSAFE_IRI_PATTERN.search(uri))
	for start in range(0, len(safe_uris), _NAME_BATCH_SIZE):
		values = " ".join(f"<{uri}>" for uri in safe_uris[start:start + _NAME_BATCH_SIZE])
		resp = session.post(
			TRIPLESTORE_SPARQL_URL,
			headers={"Accept": "application/json"},
			data={"query": (
				f"SELECT ?uri (MIN(STR(?label)) AS ?name) WHERE {{"
				f" VALUES ?uri {{ {values} }}"
				f" GRAPH ?g {{ ?uri <{SKOS.prefLabel}> ?label }}"
				f" FILTER(LANG(?label) = \"\" || LANGMATCHES(LANG(?label), \"en\"))"
				f"}} GROUP BY ?uri"
			)},
		)
		resp.raise_for_status()
		for binding in resp.json()["results"]["bindings"]:
			names[binding["uri"]["value"]] = binding["name"]["value"]
	for uri in sorted(set(uris) - names.keys()):
		print(f"No name found for <{uri}> — leaving it out of the search index", flush=True)
	return names


def _linked_names(graph, subj, predicate, names):
	return sorted(names[str(o)] for o in graph.objects(subj, predicate) if str(o) in names)


def graph_to_typesense_docs(graph: Graph, names=None):
	"""
	Convert an RDFLib Graph into a list of documents
	ready for indexing in Typesense.
	"""
	docs = {}

	for subj in set(graph.subjects()):
		# foaf:Person instances are handled by the Person-merge step, not here.
		# Indexing them individually would produce one doc per URI, conflicting with
		# the merged closure doc (one doc per connected component).
		if (subj, RDF.type, FOAF.Person) in graph:
			continue

		doc = {
			"id": str(subj),
			"type": None,
			"category": None,
			"pref_label": None,
			"labels": [],
			"description": None,
			"lyrics": None,
			"lang_family": None,
		}
		_parsed = urllib.parse.urlparse(doc["id"])
		doc["origin"] = f"{_parsed.scheme}://{_parsed.netloc}" if _parsed.netloc else None

		# type
		type_uri = None          # the rdf:type URI used (for subClassOf walk)
		is_language_special_case = False
		is_language_family = False

		# LanguageFamily instances have rdf:type eolas:LanguageFamily directly.
		# Handle them upfront before the general type loop so we can index them as
		# "Language Family" entities without requiring the LanguageFamily metaclass
		# label to be present in the graph (it's provided by eolas's ontology export,
		# but we don't want to depend on that for correctness).
		if (subj, RDF.type, EOLAS_NS.LanguageFamily) in graph:
			doc["type"] = "Language Family"
			doc["category"] = "Anthropological"
			is_language_family = True
		else:
			for o in graph.objects(subj, RDF.type):
				if is_meta_type(str(o)):
					continue

				# If the type itself has a type of LanguageFamily, then the subject is a Language.
				# Use rstrip('/') before split to handle eolas URIs with trailing slashes
				# (e.g. https://eolas.l42.eu/metadata/languagefamily/roa/ → "roa").
				if (o, RDF.type, EOLAS_NS.LanguageFamily) in graph:
					doc["type"] = "Language"
					doc["category"] = "Anthropological"
					doc["lang_family"] = str(o).rstrip('/').split('/')[-1]
					is_language_special_case = True
				else:
					doc["type"] = get_label(graph, o)
					type_uri = o
					# Prefer subject-level eolas:hasCategory (e.g. PlaceType instances like Country
					# carry their own per-instance category directly on the subject URI).  Fall back
					# to type-level (e.g. Vehicle subjects inherit category from their TransportMode
					# type, which has eolas:hasCategory on the type URI).
					subject_cats = list(graph.objects(subj, EOLAS_NS.hasCategory))
					if subject_cats:
						doc["category"] = get_label(graph, subject_cats[0])
					else:
						doc["category"] = get_category(graph, o)
				break

		# types: leaf label + deduplicated ancestor labels via rdfs:subClassOf walk.
		# LanguageFamily and Language special cases: no subClassOf walk — types is just
		# ["Language Family"] or ["Language"] respectively.
		if doc["type"]:
			if is_language_family or is_language_special_case:
				doc["types"] = [doc["type"]]
			else:
				ancestor_labels = _collect_subclass_labels(graph, type_uri) if type_uri is not None else []
				doc["types"] = [doc["type"]] + [l for l in ancestor_labels if l != doc["type"]]

		# pref_label
		for o in graph.objects(subj, SKOS.prefLabel):
			if isinstance(o, Literal):
				doc["pref_label"] = str(o)
				break

		# labels (can be multiple)
		for pred in [RDFS.label, FOAF.name]:
			for obj in graph.objects(subj, pred):
				if isinstance(obj, Literal):
					doc["labels"].append(str(obj))

		# description
		for o in graph.objects(subj, DC.description):
			if isinstance(o, Literal):
				doc["description"] = str(o)
				break

		# lyrics
		for o in graph.objects(subj, MO.lyrics):
			if isinstance(o, Literal):
				doc["lyrics"] = str(o)
				break

		# contained_in: label of the eolas:containedIn target (for places).
		# Only set when a containedIn triple exists and its target has a label.
		for contained_in_uri in graph.objects(subj, EOLAS_NS.containedIn):
			try:
				doc["contained_in"] = get_label(graph, contained_in_uri)
			except ValueError:
				pass
			break  # use the first containedIn value only

		# artist: the names of the foaf:makers (for tracks, albums, etc.).
		artists = _linked_names(graph, subj, FOAF.maker, names or {})
		if artists:
			doc["artist"] = ", ".join(artists)

		# only include if we have a type and pref_label
		if doc["type"] and doc["pref_label"]:
			docs[doc["id"]] = doc

	return list(docs.values())


def _extract_language_code(uri_str):
	"""Extract language code from a URI like
	https://eolas.l42.eu/metadata/language/fr/ -> 'fr'
	"""
	match = re.search(r'/language/([^/]+)/?$', uri_str)
	return match.group(1) if match else None

def _parse_iso8601_duration(value_str):
	"""Parse an ISO 8601 duration like PT180S to integer seconds."""
	match = re.match(r'^PT(\d+)S$', value_str)
	return int(match.group(1)) if match else None

def graph_to_track_docs(graph: Graph, names=None):
	"""
	Convert an RDFLib Graph into a list of track documents
	ready for indexing in the Typesense 'tracks' collection.
	Only includes subjects with rdf:type mo:Track.
	"""
	docs = {}

	for subj in set(graph.subjects()):
		# Only include mo:Track subjects
		if (subj, RDF.type, MO.Track) not in graph:
			continue

		doc = {"id": str(subj)}

		# title (skos:prefLabel)
		for o in graph.objects(subj, SKOS.prefLabel):
			if isinstance(o, Literal):
				doc["title"] = str(o)
				break

		if "title" not in doc:
			continue

		for field, predicate in _LINKED_FIELDS.items():
			linked = _linked_names(graph, subj, predicate, names or {})
			if linked:
				# provenance holds a single string, the rest hold lists
				doc[field] = linked[0] if field == "provenance" else linked

		# language (mmm:trackLanguage) — extract code from URI path
		languages = []
		for o in graph.objects(subj, MMM.trackLanguage):
			code = _extract_language_code(str(o))
			if code:
				languages.append(code)
		if languages:
			doc["language"] = languages

		# year (dc:date)
		for o in graph.objects(subj, DCTERMS.date):
			if isinstance(o, Literal):
				doc["year"] = str(o)
				break

		# rating (schema:ratingValue)
		for o in graph.objects(subj, SDO.ratingValue):
			if isinstance(o, Literal):
				try:
					doc["rating"] = int(str(o))
				except ValueError:
					pass
				break

		# lyrics (mo:lyrics)
		for o in graph.objects(subj, MO.lyrics):
			if isinstance(o, Literal):
				doc["lyrics"] = str(o)
				break

		# duration (mo:duration) — parse PT{n}S to integer seconds
		for o in graph.objects(subj, MO.duration):
			seconds = _parse_iso8601_duration(str(o))
			if seconds is not None:
				doc["duration"] = seconds
				break

		# comment (schema:comment)
		for o in graph.objects(subj, SDO.comment):
			if isinstance(o, Literal):
				doc["comment"] = str(o)
				break

		docs[doc["id"]] = doc

	return list(docs.values())


# ---------------------------------------------------------------------------
# Person-merge helpers: owl:sameAs closure walk + preferredIdentifier pick
# ---------------------------------------------------------------------------

def _find_primary_uri(uris: set, pref_id_pairs: dict) -> str:
	"""
	Given a set of Person URIs in a closure and a dict of preferredIdentifier edges
	(source → target), walk the chain to find the terminal URI (the one with no
	outgoing edge to another closure member). That terminal URI is the primary.

	Falls back to lexicographic min when no preferredIdentifier edges exist within
	the closure — guarantees a deterministic, reproducible result.
	"""
	# Check whether any preferredIdentifier edges exist within this closure
	edges_in_closure = {
		(s, t) for s, t in pref_id_pairs.items() if s in uris and t in uris
	}
	if not edges_in_closure:
		return min(uris)

	# Find the root(s): URIs that are NOT the target of any edge within the closure
	targets = {t for _, t in edges_in_closure}
	roots = uris - targets
	# Walk from a root (deterministic: use lexicographic min of roots)
	start = min(roots) if roots else min(uris)

	visited = set()
	current = start
	while True:
		if current in visited:
			# Cycle safety — shouldn't happen for an asymmetric property
			break
		visited.add(current)
		nxt = pref_id_pairs.get(current)
		if nxt is None or nxt not in uris:
			return current
		current = nxt
	return current


def affects_person_docs(session, uris):
	"""Return True if any of the given URIs is a person, or an artist with an owl:sameAs link."""
	values = " ".join(f"<{uri}>" for uri in uris)
	resp = session.post(
		TRIPLESTORE_SPARQL_URL,
		headers={"Accept": "application/json"},
		data={"query": (
			f"ASK {{ VALUES ?uri {{ {values} }}"
			f" {{ GRAPH ?g {{ ?uri a <{FOAF_PERSON}> }} }}"
			f" UNION {{ GRAPH ?g2 {{ ?uri a <{MO_MUSIC_ARTIST}> }} GRAPH ?g3 {{ ?uri <{OWL_SAME_AS}> ?person }} }}"
			f"}}"
		)},
	)
	resp.raise_for_status()
	return resp.json()["boolean"]


def compute_person_closures(session, contacts_graph_uri: str) -> list:
	"""
	Query the triplestore for all foaf:Person and linked mo:MusicArtist URIs, compute
	symmetric transitive owl:sameAs closures (connected components), and for each
	closure determine:
	  - the primary URI (via preferredIdentifier walk, or lexicographic fallback)
	  - the secondary URIs (rest of the closure)
	  - whether any URI in the closure is from lucos_contacts (is_contact)
	  - the lucos_contacts URI for the closure, if any (contact_uri)

	Returns a list of (primary_uri, secondary_uris_sorted_list, is_contact, contact_uri)
	tuples. contact_uri is None when is_contact is False; the two are derived from the
	same intersection so they can never disagree. When a closure contains more than one
	lucos_contacts URI (two contact records erroneously sameAs-linked), the lexicographic
	min is picked — deterministic, consistent with the primary-URI fallback above — and a
	warning is printed.

	Single-URI Persons (no sameAs links) are included as single-element closures.

	mo:MusicArtist URIs are included when they have at least one owl:sameAs link to a
	known foaf:Person (e.g. a solo artist who is also an eolas Person via ADR-0009).
	Standalone Artists (no sameAs link) are NOT included — they flow through the
	generic graph_to_typesense_docs path instead.
	"""
	# 1. Get all foaf:Person URIs across all named graphs
	resp = session.post(
		TRIPLESTORE_SPARQL_URL,
		headers={"Accept": "application/json"},
		data={"query": f"SELECT DISTINCT ?p WHERE {{ GRAPH ?g {{ ?p a <{FOAF_PERSON}> }} }}"},
	)
	resp.raise_for_status()
	# These URIs get pasted into the labels query, so only safe IRIs are used
	all_persons = {binding_iri(b["p"]) for b in resp.json()["results"]["bindings"]} - {None}
	if not all_persons:
		return []

	# 2. Get all owl:sameAs triples where the subject is a foaf:Person OR a
	# mo:MusicArtist (ADR-0009 identity link: media Artist owl:sameAs eolas Person).
	# The inferred graph is left out, as it keeps the reverse of a removed link until
	# the next rebuild.  Reverse edges are added when building the adjacency map below.
	resp = session.post(
		TRIPLESTORE_SPARQL_URL,
		headers={"Accept": "application/json"},
		data={"query": (
			f"SELECT DISTINCT ?a ?b WHERE {{"
			f" GRAPH ?g {{ ?a <{OWL_SAME_AS}> ?b }}"
			f" FILTER(?g != <urn:lucos:inferred>)"
			f" {{ GRAPH ?g2 {{ ?a a <{FOAF_PERSON}> }} }}"
			f" UNION {{ GRAPH ?g3 {{ ?a a <{MO_MUSIC_ARTIST}> }} }}"
			f"}}"
		)},
	)
	resp.raise_for_status()
	same_as_pairs = [
		(binding_iri(b["a"]), b["b"]["value"])
		for b in resp.json()["results"]["bindings"]
		if b["b"]["type"] == "uri" and b["b"]["value"] in all_persons  # target must be a known Person
	]
	same_as_pairs = [(a, b) for a, b in same_as_pairs if a is not None]

	# Derive the set of MusicArtist URIs that participate in at least one Person
	# closure (i.e. have an explicit owl:sameAs to a known Person).  Standalone
	# Artists with no link stay out of this step and flow through the generic path.
	all_agents = {a for a, _b in same_as_pairs if a not in all_persons}
	all_merge_uris = all_persons | all_agents

	# 3. Build adjacency map for BFS (bidirectional edges).
	# Only the asserted direction comes back from SPARQL, so add the reverse edge
	# too, to ensure the BFS can reach each end from the other.
	adjacency = {u: set() for u in all_merge_uris}
	for a, b in same_as_pairs:
		adjacency.setdefault(a, set()).add(b)
		adjacency.setdefault(b, set()).add(a)

	# 4. Compute connected components (closures) via BFS
	visited = set()
	closures = []
	for uri in sorted(all_merge_uris):
		if uri in visited:
			continue
		component = set()
		queue = [uri]
		while queue:
			node = queue.pop()
			if node in component:
				continue
			component.add(node)
			for neighbor in adjacency.get(node, set()):
				if neighbor not in component:
					queue.append(neighbor)
		visited |= component
		closures.append(component)

	# 5. Get all preferredIdentifier edges from foaf:Person OR mo:MusicArtist subjects
	# (filtered to known merge URIs on both ends).
	resp = session.post(
		TRIPLESTORE_SPARQL_URL,
		headers={"Accept": "application/json"},
		data={"query": (
			f"SELECT DISTINCT ?s ?o WHERE {{"
			f" GRAPH ?g {{ ?s <{PREFERRED_IDENTIFIER}> ?o }}"
			f" {{ GRAPH ?g2 {{ ?s a <{FOAF_PERSON}> }} }}"
			f" UNION {{ GRAPH ?g3 {{ ?s a <{MO_MUSIC_ARTIST}> }} }}"
			f"}}"
		)},
	)
	resp.raise_for_status()
	pref_id_pairs = {}
	for b in resp.json()["results"]["bindings"]:
		s, o = b["s"]["value"], b["o"]["value"]
		if s in all_merge_uris and o in all_merge_uris:
			pref_id_pairs[s] = o

	# 6. Get all subjects in the contacts source graph (to determine is_contact)
	resp = session.post(
		TRIPLESTORE_SPARQL_URL,
		headers={"Accept": "application/json"},
		data={"query": (
			f"SELECT DISTINCT ?s WHERE {{ GRAPH <{contacts_graph_uri}> {{ ?s ?p ?o }} }}"
		)},
	)
	resp.raise_for_status()
	contacts_uris = {b["s"]["value"] for b in resp.json()["results"]["bindings"]}

	# 7. Build result list
	result = []
	for component in closures:
		primary = _find_primary_uri(component, pref_id_pairs)
		secondary = sorted(component - {primary})
		component_contacts_uris = component & contacts_uris
		is_contact = bool(component_contacts_uris)
		contact_uri = None
		if component_contacts_uris:
			contact_uri = min(component_contacts_uris)
			if len(component_contacts_uris) > 1:
				print(
					f"Warning: Person closure with primary <{primary}> has "
					f"{len(component_contacts_uris)} lucos_contacts URIs "
					f"({sorted(component_contacts_uris)}) — picking lexicographic "
					f"min <{contact_uri}> as contact_uri",
					flush=True,
				)
		result.append((primary, secondary, is_contact, contact_uri))
	return result


def _is_english_or_untagged(binding_value: dict) -> bool:
	"""Return True if a SPARQL JSON binding value is an untagged or English literal."""
	lang = binding_value.get("xml:lang", "")
	return lang == "" or lang == "en"


def _query_person_type_category(session) -> tuple:
	"""
	Query the triplestore for the type label (rdfs:label of foaf:Person) and the
	category label (via eolas:hasCategory).  Returns (type_label, category_label),
	either of which may be None if not found.

	SPARQL FILTERs restrict results to English or untagged literals.  Python-side
	iteration provides defence-in-depth: if the triplestore returns a non-English
	binding despite the FILTER, it is skipped.
	"""
	resp = session.post(
		TRIPLESTORE_SPARQL_URL,
		headers={"Accept": "application/json"},
		data={"query": (
			f"SELECT ?type_label ?cat_label WHERE {{"
			f" {{"
			f"  GRAPH ?g {{ <{FOAF_PERSON}> <{RDFS.label}> ?type_label }}"
			f" }} UNION {{"
			f"  GRAPH ?g {{ <{FOAF_PERSON}> <{SKOS.prefLabel}> ?type_label }}"
			f" }}"
			f" FILTER(LANG(?type_label) = \"\" || LANGMATCHES(LANG(?type_label), \"en\"))"
			f" OPTIONAL {{"
			f"  GRAPH ?g2 {{ <{FOAF_PERSON}> <{EOLAS_HAS_CATEGORY}> ?cat }}"
			f"  GRAPH ?g3 {{ ?cat <{SKOS.prefLabel}> ?cat_label }}"
			f"  FILTER(LANG(?cat_label) = \"\" || LANGMATCHES(LANG(?cat_label), \"en\"))"
			f" }}"
			f"}}"
		)},
	)
	resp.raise_for_status()
	bindings = resp.json()["results"]["bindings"]
	for b in bindings:
		type_val = b.get("type_label", {})
		cat_val = b.get("cat_label", {})
		if not _is_english_or_untagged(type_val):
			continue
		if cat_val and not _is_english_or_untagged(cat_val):
			continue
		return (type_val.get("value"), cat_val.get("value") if cat_val else None)
	return (None, None)


def _query_person_labels_batch(session, uris: set) -> dict:
	"""
	For a set of Person URIs, query the triplestore for skos:prefLabel, foaf:name,
	and rdfs:label values.

	Returns a dict keyed by URI:
	  {"pref_label": str | None, "names": [str, ...]}
	"""
	if not uris:
		return {}
	values = " ".join(f"<{u}>" for u in sorted(uris))
	resp = session.post(
		TRIPLESTORE_SPARQL_URL,
		headers={"Accept": "application/json"},
		data={"query": (
			f"SELECT ?s ?pred ?label WHERE {{"
			f" GRAPH ?g {{"
			f"  VALUES ?s {{ {values} }}"
			f"  VALUES ?pred {{ <{SKOS.prefLabel}> <{FOAF.name}> <{RDFS.label}> }}"
			f"  ?s ?pred ?label"
			f" }}"
			f"}}"
		)},
	)
	resp.raise_for_status()
	result = {u: {"pref_label": None, "names": []} for u in uris}
	for b in resp.json()["results"]["bindings"]:
		uri = b["s"]["value"]
		pred = b["pred"]["value"]
		label = b["label"]["value"]
		if pred == str(SKOS.prefLabel):
			if result[uri]["pref_label"] is None:
				result[uri]["pref_label"] = label
		else:  # foaf:name or rdfs:label → goes into names
			if label not in result[uri]["names"]:
				result[uri]["names"].append(label)
	return result


def update_person_docs_in_searchindex(session, contacts_graph_uri: str) -> set:
	"""Rebuild the Person docs, one run at a time so an older run can't finish last."""
	with _index_lock:
		return _update_person_docs(session, contacts_graph_uri)


def _update_person_docs(session, contacts_graph_uri: str) -> set:
	"""
	Compute foaf:Person closures from the triplestore, upsert one merged search-index
	document per closure, delete secondary-URI docs from the index, and return the
	set of primary URIs (to be included in valid_item_ids for cleanup purposes).

	Each merged doc includes:
	  - id: primary URI
	  - type, category: from foaf:Person's RDF metadata in the triplestore
	  - pref_label: primary URI's skos:prefLabel, or first foaf:name in closure
	  - labels: all foaf:name / rdfs:label values across the closure
	  - secondary_uris: sorted list of non-primary URIs in the closure
	  - is_contact: True iff any URI in the closure was fetched from lucos_contacts
	  - contact_uri: the lucos_contacts URI for the closure, or None if is_contact is False
	"""
	closures = compute_person_closures(session, contacts_graph_uri)
	if not closures:
		print("No foaf:Person instances found in triplestore — skipping Person merge step", flush=True)
		return set()

	# Query type/category for foaf:Person once (same for all Persons)
	(type_label, category_label) = _query_person_type_category(session)
	if not type_label or not category_label:
		print(
			"Warning: foaf:Person has no type/category metadata in triplestore — "
			"skipping Person docs",
			flush=True,
		)
		return set()

	# Query labels for all Person URIs in one batch
	all_uris = {uri for primary, secondary, _, _ in closures for uri in [primary] + secondary}
	labels_by_uri = _query_person_labels_batch(session, all_uris)

	docs_to_upsert = []
	primary_ids = set()
	secondary_ids = set()

	for primary, secondary, is_contact, contact_uri in closures:
		# Determine pref_label: prefer primary's skos:prefLabel, fall back to any foaf:name in closure
		pref_label = labels_by_uri.get(primary, {}).get("pref_label")
		if pref_label is None:
			for uri in [primary] + secondary:
				names = labels_by_uri.get(uri, {}).get("names", [])
				if names:
					pref_label = names[0]
					break

		if pref_label is None:
			print(
				f"Warning: no label found for Person closure with primary <{primary}> — skipping",
				flush=True,
			)
			continue

		# Collect all name-style labels across the closure
		all_names = []
		for uri in [primary] + secondary:
			for name in labels_by_uri.get(uri, {}).get("names", []):
				if name not in all_names:
					all_names.append(name)

		_parsed_primary = urllib.parse.urlparse(primary)
		doc = {
			"id": primary,
			"type": type_label,
			"types": [type_label],
			"category": category_label,
			"pref_label": pref_label,
			"labels": all_names,
			"secondary_uris": secondary,
			"is_contact": is_contact,
			"contact_uri": contact_uri,
			"origin": f"{_parsed_primary.scheme}://{_parsed_primary.netloc}" if _parsed_primary.netloc else None,
		}
		docs_to_upsert.append(doc)
		primary_ids.add(primary)
		secondary_ids.update(secondary)

	# Upsert merged Person docs
	if docs_to_upsert:
		results = typesense_client.collections["items"].documents.import_(
			docs_to_upsert, {"action": "upsert"}
		)
		for result in results:
			if not result["success"]:
				raise ValueError(f"Error upserting Person doc: {result['error']}")
		print(
			f"Upserted {len(docs_to_upsert)} Person documents to items collection",
			flush=True,
		)

	# Delete secondary URI docs (they are now subsumed by the primary's merged doc)
	for doc_id in sorted(secondary_ids):
		try:
			escaped_id = urllib.parse.quote_plus(doc_id)
			typesense_client.collections["items"].documents[escaped_id].delete()
		except Exception as e:
			# Not indexed individually — that's fine
			print(
				f"Note: could not delete secondary Person doc <{doc_id}>: {e}",
				flush=True,
			)
	if secondary_ids:
		print(
			f"Deleted {len(secondary_ids)} secondary Person URI doc(s) from items collection",
			flush=True,
		)

	return primary_ids


typesense_client = typesense.Client({
    "nodes": [{
        "host": "search",
        "port": "8108",
        "protocol": "http",
    }],
    "api_key": KEY_LUCOS_ARACHNE,
    "connection_timeout_seconds": 30
})


def _lookup_linked_names(session, graph):
	"""Return {uri: name} for the items which the graph's subjects link to."""
	linked = {str(o) for predicate in _LINKED_FIELDS.values() for o in graph.objects(None, predicate) if isinstance(o, URIRef)}
	return lookup_names(session, linked)

def _upsert(collection, docs, source):
	"""Upsert documents into a collection, returning their IDs."""
	if not docs:
		return set()
	results = typesense_client.collections[collection].documents.import_(docs, {"action": "upsert"})
	for result in results:
		if not result["success"]:
			raise ValueError(f"Error returned from {collection} search index upsert: {result['error']}")
	print(f"Upserted {len(results)} documents to {collection} collection from {source}", flush=True)
	return {doc["id"] for doc in docs}

def update_searchindex(session, system, content, content_type):
	"""
	Upserts documents into the search index from the given system's RDF content.
	Returns a tuple of (item_ids, track_ids) that were upserted.
	"""
	if not system.startswith("lucos_"):
		return (set(), set())
	g = Graph()
	g.parse(data=content, format=content_type)
	with _index_lock:
		names = _lookup_linked_names(session, g)
		(docs, track_docs) = (graph_to_typesense_docs(g, names), graph_to_track_docs(g, names))
		if not docs:
			print(f"No docs updated in search index, from {system}", flush=True)
		return (_upsert("items", docs, system), _upsert("tracks", track_docs, system))

def refresh_linked_tracks(session, uri, graph_uri):
	"""Rebuild the tracks collection's documents for the tracks in graph_uri which link to uri."""
	predicates = " ".join(f"<{predicate}>" for predicate in _LINKED_FIELDS.values())
	with _index_lock:
		resp = session.post(
			TRIPLESTORE_SPARQL_URL,
			headers={"Accept": "text/turtle"},
			data={"query": (
				f"CONSTRUCT {{ ?track ?p ?o }} WHERE {{ GRAPH <{graph_uri}> {{"
				f" {{ SELECT DISTINCT ?track WHERE {{ VALUES ?link {{ {predicates} }} ?track ?link <{uri}> ; a <{MO.Track}> }} }}"
				f" ?track ?p ?o }} }}"
			)},
		)
		resp.raise_for_status()
		g = Graph()
		g.parse(data=resp.text, format="turtle")
		if len(g) > 0:
			# Track triples only, without the type metadata the items collection needs
			track_docs = graph_to_track_docs(g, _lookup_linked_names(session, g))
			_upsert("tracks", track_docs, f"tracks linking to <{uri}>")

def _get_all_doc_ids(collection_name):
	"""Export all document IDs from a Typesense collection."""
	ids = set()
	jsonl = typesense_client.collections[collection_name].documents.export({"include_fields": "id"})
	for line in jsonl.strip().split("\n"):
		if line:
			ids.add(json.loads(line)["id"])
	return ids


def cleanup_searchindex(valid_item_ids, valid_track_ids):
	"""
	Remove documents from the search index that are not in the provided sets.
	This cleans up stale docs that were deleted from data sources but not
	removed from the index (e.g. due to a missed webhook).
	Skips cleanup for a collection if no valid IDs were provided, to avoid
	accidentally wiping all data when sources return empty results.
	"""
	if valid_item_ids:
		existing_item_ids = _get_all_doc_ids("items")
		stale_item_ids = existing_item_ids - valid_item_ids
		for doc_id in stale_item_ids:
			escaped_id = urllib.parse.quote_plus(doc_id)
			typesense_client.collections["items"].documents[escaped_id].delete()
		if stale_item_ids:
			print(f"Cleaned up {len(stale_item_ids)} stale documents from items collection")
	else:
		print("Warning: no items ingested — skipping items collection cleanup")

	if valid_track_ids:
		existing_track_ids = _get_all_doc_ids("tracks")
		stale_track_ids = existing_track_ids - valid_track_ids
		for doc_id in stale_track_ids:
			escaped_id = urllib.parse.quote_plus(doc_id)
			typesense_client.collections["tracks"].documents[escaped_id].delete()
		if stale_track_ids:
			print(f"Cleaned up {len(stale_track_ids)} stale documents from tracks collection")
	else:
		print("Warning: no tracks ingested — skipping tracks collection cleanup")


def delete_doc_in_searchindex(system, doc_id):
	if not system.startswith("lucos_"):
		return

	# Typesense library doesn't do escaping when it's needed.
	escaped_id = urllib.parse.quote_plus(doc_id)
	# It may not exist in either collection, eg a linked contact has no items document of its own
	for collection in ("items", "tracks"):
		try:
			typesense_client.collections[collection].documents[escaped_id].delete()
		except typesense.exceptions.ObjectNotFound:
			pass

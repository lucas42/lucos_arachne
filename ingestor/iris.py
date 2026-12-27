"""Checks on stored values before they're pasted into SPARQL or Turtle."""
import re

# Characters which could close an <IRI> early
UNSAFE_IRI_PATTERN = re.compile(r'[\s<>"{}|^`\\\x00-\x1f\x7f-\x9f]')


def binding_iri(term):
	"""Return the IRI from a SPARQL JSON result term, or None if it can't be used as one.

	Literals and unsafe IRIs are logged.  Blank nodes are skipped quietly, as ontologies are full of them.
	"""
	if term.get("type") == "bnode":
		return None
	if term.get("type") != "uri" or UNSAFE_IRI_PATTERN.search(term["value"]):
		print(f"Skipping stored value which isn't a safe IRI: {term['value']!r}", flush=True)
		return None
	return term["value"]

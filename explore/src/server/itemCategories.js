// Looks up the categories of the items a page links to, so that the links can be
// coloured to match.

const SAFE_IRI = /^[a-z][a-z0-9+.-]*:[^<>"{}|^`\\\x00-\x20]*$/i;

// Every `uri` property anywhere within the data a page is rendered from
export function collectUris(data, found = new Set()) {
	if (data && typeof data === 'object') {
		if (typeof data.uri === 'string' && SAFE_IRI.test(data.uri)) found.add(data.uri);
		for (const child of Object.values(data)) collectUris(child, found);
	}
	return found;
}

// A Map of URI to category name. Where there are several, the alphabetically
// first. A failure only costs the colours, so it isn't allowed to break the page.
export async function itemCategories(data, sparql) {
	const categories = new Map();
	const uris = [...collectUris(data)];
	if (uris.length === 0) return categories;
	try {
		const bindings = await sparql(`
			PREFIX eolas: <https://eolas.l42.eu/ontology/>
			PREFIX skos: <http://www.w3.org/2004/02/skos/core#>
			SELECT DISTINCT ?uri ?label WHERE {
				VALUES ?uri { ${uris.map(uri => `<${uri}>`).join(' ')} }
				?uri a ?type .
				?type eolas:hasCategory ?category .
				?category skos:prefLabel ?label .
				FILTER(LANG(?label) = 'en')
			}
		`);
		for (const { uri, label } of bindings) {
			const current = categories.get(uri.value);
			if (!current || label.value.localeCompare(current) < 0) categories.set(uri.value, label.value);
		}
	} catch (error) {
		console.error(`Category lookup failed: ${error.message}`);
	}
	return categories;
}

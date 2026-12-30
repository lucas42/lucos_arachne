// Groups the places inside a place by their type

const PLACE_TYPE_PREFIX = 'https://eolas.l42.eu/metadata/placetype/';

// Roughly largest to smallest. Types not listed here follow, alphabetically.
const TYPE_ORDER = [
	32, 1, 2, 31, 3, 4, // Universe, Galaxy, Planetary System, Star, Planet, Natural Satellite
	5, 6, // Continent, Ocean
	9, 17, 19, 12, 18, 11, 10, 15, // Country, Dependent Territory, Tribal Nation, Autonomous Area, State, Province, Region, County
	13, 20, 22, 14, // City, Town, Village, Neighbourhood
	16, 26, 35, 29, 7, 24, 21, 36, 37, 30, 33, 27, 40, // Sea, Sea Inlet, Strait, Lake, River, Archipelago, Island, Peninsula, Mountain Range, Mountain, Beach, AONB, Park (was Common)
	23, 38, 28, 34, 25, 8, // Road, Piazza, Airport, Walking Trail, Historical Site, Supernatural Realm
].map(id => `${PLACE_TYPE_PREFIX}${id}/`);

const OTHER = { label: 'Other' };

const rank = type => type === OTHER ? Infinity : (TYPE_ORDER.indexOf(type.uri) + 1) || TYPE_ORDER.length + 1;
const sortKey = value => value.label.replace(/[^\p{L}\p{N}]/gu, '');
const byLabel = (a, b) => sortKey(a).localeCompare(sortKey(b));
const byRank = (a, b) => (rank(a) - rank(b)) || byLabel(a, b);

/** A Map of URI to that place's type, as { uri, label } */
export async function placeTypes(values, sparql) {
	const types = new Map();
	const uris = values.filter(value => value.uri).map(value => `<${value.uri}>`);
	if (uris.length === 0) return types;
	const bindings = await sparql(`
		PREFIX skos: <http://www.w3.org/2004/02/skos/core#>
		SELECT ?uri ?type ?label WHERE {
			VALUES ?uri { ${uris.join(' ')} }
			?uri a ?type .
			?type skos:prefLabel ?label .
			FILTER(STRSTARTS(STR(?type), "${PLACE_TYPE_PREFIX}") && LANG(?label) IN ('', 'en'))
		}
	`);
	for (const row of bindings) {
		const type = { uri: row.type.value, label: row.label.value };
		const current = types.get(row.uri.value);
		if (!current || byRank(type, current) < 0) types.set(row.uri.value, type);
	}
	return types;
}

/**
 * A Map of URI to plain name, for places labelled "Name (Type)". eolas also
 * publishes the plain name, as one of the rdfs:labels alongside any other names.
 */
export async function plainNames(values, types, sparql) {
	const names = new Map();
	const bracketed = values.filter(value => types.has(value.uri) && value.label.endsWith(` (${types.get(value.uri).label})`));
	if (bracketed.length === 0) return names;
	const bindings = await sparql(`
		PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>
		SELECT ?uri ?name WHERE {
			VALUES ?uri { ${bracketed.map(value => `<${value.uri}>`).join(' ')} }
			?uri rdfs:label ?name .
		}
	`);
	const labels = new Map(bracketed.map(value => [value.uri, value.label]));
	for (const { uri, name } of bindings) {
		if (labels.get(uri.value) === `${name.value} (${types.get(uri.value).label})`) names.set(uri.value, name.value);
	}
	return names;
}

/** @returns [{ label, values }] in the order they should be shown */
export function groupByType(values, types, names = new Map()) {
	const groups = new Map();
	for (const value of values) {
		const type = types.get(value.uri) ?? OTHER;
		const key = type.uri ?? '';
		if (!groups.has(key)) groups.set(key, { type, values: [] });
		groups.get(key).values.push(names.has(value.uri) ? { ...value, label: names.get(value.uri) } : value);
	}
	return [...groups.values()]
		.sort((a, b) => byRank(a.type, b.type))
		.map(group => ({ label: group.type.label, values: group.values.sort(byLabel) }));
}

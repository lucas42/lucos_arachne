// Looks up the artists of any tracks a page lists, to show beside them

import { collectUris } from './itemCategories.js';

/**
 * A Map of track URI to its artists, as [{ uri, label }] in name order.
 * A track is left out if its only artist is the page's own item, as that goes
 * without saying. A failure only costs the names, so it isn't allowed to break
 * the page.
 */
export async function trackArtists(data, ownUris, sparql) {
	const artists = new Map();
	const uris = [...collectUris(data)];
	if (uris.length === 0) return artists;
	try {
		const bindings = await sparql(`
			PREFIX foaf: <http://xmlns.com/foaf/0.1/>
			PREFIX mo: <http://purl.org/ontology/mo/>
			PREFIX skos: <http://www.w3.org/2004/02/skos/core#>
			SELECT DISTINCT ?track ?artist ?label WHERE {
				VALUES ?track { ${uris.map(uri => `<${uri}>`).join(' ')} }
				?track a mo:Track ; foaf:maker ?artist .
				?artist skos:prefLabel ?label .
			}
		`);
		for (const { track, artist, label } of bindings) {
			const found = artists.get(track.value) ?? [];
			if (!found.some(other => other.uri === artist.value)) found.push({ uri: artist.value, label: label.value });
			artists.set(track.value, found);
		}
		for (const [track, found] of artists) {
			if (found.length === 1 && ownUris.includes(found[0].uri)) artists.delete(track);
			else found.sort((a, b) => a.label.localeCompare(b.label));
		}
	} catch (error) {
		console.error(`Artist lookup failed: ${error.message}`);
	}
	return artists;
}

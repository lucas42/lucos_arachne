// Looks up the artists of any tracks a page lists, to show beside them

import { collectUris } from './itemCategories.js';

/** The title, without a trailing "(…)" which only names the track's own artists */
export function withoutOwnArtist(title, names) {
	const listed = names.length > 1 ? [names.join(', '), `${names.slice(0, -1).join(', ')} and ${names.at(-1)}`] : [];
	for (const name of [...names, ...listed]) {
		const suffix = ` (${name})`;
		if (title.length > suffix.length && title.slice(-suffix.length).toLowerCase() === suffix.toLowerCase()) {
			return title.slice(0, -suffix.length);
		}
	}
	return title;
}

/**
 * A Map with an entry for each track among the URIs in the data, as
 * { artists: [{ uri, label }], names: [String] }, both in name order.
 * `artists` are the ones to show, so is empty where the only one is the page's
 * own item, as that goes without saying. A failure only costs the names, so it
 * isn't allowed to break the page.
 */
export async function trackArtists(data, ownUris, sparql) {
	const tracks = new Map();
	const uris = [...collectUris(data)];
	if (uris.length === 0) return tracks;
	try {
		const bindings = await sparql(`
			PREFIX foaf: <http://xmlns.com/foaf/0.1/>
			PREFIX mo: <http://purl.org/ontology/mo/>
			PREFIX skos: <http://www.w3.org/2004/02/skos/core#>
			SELECT DISTINCT ?track ?artist ?label WHERE {
				VALUES ?track { ${uris.map(uri => `<${uri}>`).join(' ')} }
				?track a mo:Track .
				OPTIONAL { ?track foaf:maker ?artist . ?artist skos:prefLabel ?label }
			}
		`);
		for (const { track, artist, label } of bindings) {
			const found = tracks.get(track.value)?.artists ?? [];
			if (artist && !found.some(other => other.uri === artist.value)) found.push({ uri: artist.value, label: label.value });
			tracks.set(track.value, { artists: found });
		}
		for (const track of tracks.values()) {
			track.artists.sort((a, b) => a.label.localeCompare(b.label));
			track.names = track.artists.map(artist => artist.label);
			if (track.artists.length === 1 && ownUris.includes(track.artists[0].uri)) track.artists = [];
		}
	} catch (error) {
		console.error(`Artist lookup failed: ${error.message}`);
	}
	return tracks;
}

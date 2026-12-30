// Chooses at most one image for an item. In order of preference:
//   1. a lucOS image of the item itself: a contact's profile picture first
//   2. a Wikimedia image of the item itself
//   3. an image of something broader: a track's album, then a track or album's
//      artist, or the nearest containing place which has one
// Anyone in lucos_contacts only ever gets a lucOS image.

import { imagePath } from './images.js';

const CONTACTS_ORIGIN = 'https://contacts.l42.eu/';
const EOLAS_GRAPH = 'https://eolas.l42.eu/metadata/all/data/';
const DBPEDIA_PREFIX = 'http://dbpedia.org/resource/';
// The list of profile pictures, which is also the name of the graph it's imported into
const PHOTOS_GRAPH = 'https://photos.l42.eu/people/profile-pictures';
const PROFILE_PICTURE = /^https:\/\/photos\.l42\.eu\/people\/by-contact\/[1-9][0-9]*\/profile-picture$/;

const MUSIC_ARTIST = 'http://purl.org/ontology/mo/MusicArtist';
const PERSON = 'http://xmlns.com/foaf/0.1/Person';
const TRACK = 'http://purl.org/ontology/mo/Track';
const ALBUM = 'http://purl.org/ontology/mo/Record';

const PREFIXES = `
	PREFIX eolas: <https://eolas.l42.eu/ontology/>
	PREFIX foaf: <http://xmlns.com/foaf/0.1/>
	PREFIX media: <https://media-api.l42.eu/ontology#>
	PREFIX owl: <http://www.w3.org/2002/07/owl#>
	PREFIX skos: <http://www.w3.org/2004/02/skos/core#>
`;

const values = uris => uris.map(u => `<${u}>`).join(' ');
const englishFilter = name => `FILTER(LANG(?${name}) = "" || LANGMATCHES(LANG(?${name}), "en"))`;
// Results get written into later queries, so only ever take URIs from them
const uriOf = binding => binding?.type === 'uri' ? binding.value : null;
const distinct = (rows, key) => [...new Set(rows.map(r => uriOf(r[key])).filter(Boolean))];

function wikipediaTitle(dbpediaUri) {
	const slug = dbpediaUri.slice(DBPEDIA_PREFIX.length);
	try {
		return decodeURIComponent(slug);
	} catch {
		return slug;
	}
}

/**
 * @param sparql     runs a query over the union of all graphs, returning bindings
 * @param rawSparql  as above, on an endpoint which supports GRAPH clauses
 * @param wikimedia  see createWikimediaLookup
 */
export function createImageChooser({ sparql, rawSparql, wikimedia, timeoutMs = 2500 }) {

	// A source which fails shouldn't stop the next one being tried.
	async function attempt(source) {
		try {
			return await source();
		} catch (error) {
			console.error(`Image lookup failed: ${error.message} ${error.cause?.code ?? ''}`);
			return null;
		}
	}

	// The first lucos_images image of any of these, or of anything the same as them, in the order given.
	async function lucosImage(uris) {
		const rows = await sparql(`${PREFIXES}
			SELECT ?item ?image WHERE {
				VALUES ?item { ${values(uris)} }
				?item owl:sameAs* ?same .
				?same foaf:depiction ?image .
			}
		`);
		for (const uri of uris) {
			const urls = distinct(rows.filter(r => r.item.value === uri), 'image').sort();
			const url = urls.map(imagePath).find(Boolean);
			if (url) return { url, width: null, height: null, credit: null };
		}
		return null;
	}

	// The browser loads these from lucos_photos, which decides whether this viewer may
	// see them. Only its own list is believed, as other sources can use depiction too.
	async function profilePicture(contactUris) {
		const rows = await rawSparql(`${PREFIXES}
			SELECT ?item ?image WHERE {
				VALUES ?item { ${values(contactUris)} }
				GRAPH <${PHOTOS_GRAPH}> { ?item foaf:depiction ?image }
			}
		`);
		const url = contactUris.flatMap(uri => distinct(rows.filter(r => r.item.value === uri), 'image').sort())
			.find(url => PROFILE_PICTURE.test(url));
		return url ? { url, width: null, height: null, credit: null } : null;
	}

	// The album of a track, if it's only on one.
	async function albumOfTrack(closureUris) {
		const rows = await sparql(`${PREFIXES}
			SELECT ?album ?name WHERE {
				VALUES ?track { ${values(closureUris)} }
				?track media:onAlbum ?album .
				OPTIONAL { ?album skos:prefLabel ?name . ${englishFilter('name')} }
			}
		`);
		const albums = distinct(rows, 'album');
		if (albums.length !== 1) return null;
		const image = await lucosImage(albums);
		if (!image) return null;
		const name = rows.find(r => r.name)?.name.value ?? albums[0];
		return { ...image, isPerson: false, related: { uri: albums[0], name, relation: 'album' } };
	}

	// The artist of a track, or of an album whose tracks are all by one artist.
	async function artistOfWork(closureUris) {
		const rows = await sparql(`${PREFIXES}
			SELECT ?track ?maker ?name WHERE {
				{ VALUES ?track { ${values(closureUris)} } ?track a <${TRACK}> }
				UNION { VALUES ?album { ${values(closureUris)} } ?track media:onAlbum ?album }
				OPTIONAL { ?track foaf:maker ?maker . OPTIONAL { ?maker skos:prefLabel ?name . ${englishFilter('name')} } }
			}
		`);
		const makers = distinct(rows, 'maker');
		if (makers.length !== 1 || rows.some(r => !uriOf(r.maker))) return null;
		const photo = await lucosImage(makers);
		if (!photo) return null;
		const name = rows.find(r => r.name)?.name.value ?? makers[0];
		return { ...photo, isPerson: true, related: { uri: makers[0], name, relation: 'artist' } };
	}

	// DBpedia links are only followed where lucos_eolas published them.
	async function wikipediaTitles(uris) {
		const rows = await rawSparql(`${PREFIXES}
			SELECT ?item ?link WHERE {
				VALUES ?item { ${values(uris)} }
				GRAPH <${EOLAS_GRAPH}> { ?item owl:sameAs ?link }
				FILTER(STRSTARTS(STR(?link), "${DBPEDIA_PREFIX}"))
			}
		`);
		// Keep the order of preference given by `uris`
		return uris.flatMap(uri => rows
			.filter(r => r.item.value === uri)
			.map(r => ({ uri, title: wikipediaTitle(r.link.value) }))
			.sort((a, b) => a.title.localeCompare(b.title)));
	}

	async function wikimediaImage(uris) {
		const links = await wikipediaTitles(uris);
		if (links.length === 0) return null;
		const found = await wikimedia(links.map(l => l.title));
		if (!found) return null;
		return { ...found.image, uri: links.find(l => l.title === found.title).uri };
	}

	// Looked up on its own: joined to the places query, this takes seconds on real data.
	async function typeName(typeUris) {
		if (typeUris.length === 0) return null;
		const rows = await sparql(`${PREFIXES}
			SELECT ?typeName WHERE {
				VALUES ?type { ${values(typeUris)} }
				?type skos:prefLabel ?typeName . ${englishFilter('typeName')}
			} ORDER BY ?typeName LIMIT 1
		`);
		return rows[0]?.typeName.value.toLowerCase() ?? null;
	}

	// containedIn is transitive, so every containing place is listed directly. The
	// nearest is the one which is itself contained in the most others.
	async function containingPlaceImage(closureUris) {
		const rows = await sparql(`${PREFIXES}
			SELECT ?place ?name ?type ?higher WHERE {
				VALUES ?item { ${values(closureUris)} }
				?item eolas:containedIn ?place .
				OPTIONAL { ?place skos:prefLabel ?name . ${englishFilter('name')} }
				OPTIONAL { ?place a ?type }
				OPTIONAL { ?place eolas:containedIn ?higher }
			}
		`);
		const places = new Map();
		for (const row of rows) {
			const uri = uriOf(row.place);
			if (!uri || closureUris.includes(uri)) continue;
			if (!places.has(uri)) places.set(uri, { uri, name: row.name?.value ?? uri, types: new Set(), higher: new Set() });
			if (uriOf(row.type)) places.get(uri).types.add(row.type.value);
			if (uriOf(row.higher)) places.get(uri).higher.add(row.higher.value);
		}
		if (places.size === 0) return null;
		const nearestFirst = [...places.values()].sort((a, b) => b.higher.size - a.higher.size || a.name.localeCompare(b.name));
		const image = await wikimediaImage(nearestFirst.map(p => p.uri));
		if (!image) return null;
		const { uri, name, types } = places.get(image.uri);
		const relation = await typeName([...types]) ?? 'place';
		return { ...image, isPerson: false, related: { uri, name, relation } };
	}

	async function choose(primaryUri, closureUris) {
		const typeRows = await sparql(`
			SELECT DISTINCT ?type WHERE {
				VALUES ?item { ${values(closureUris)} }
				?item a ?type .
			}
		`);
		const types = new Set(distinct(typeRows, 'type'));
		const contactUris = closureUris.filter(u => u.startsWith(CONTACTS_ORIGIN)).sort();
		const isContact = contactUris.length > 0;
		const isPerson = isContact || types.has(PERSON) || types.has(MUSIC_ARTIST);

		const ordered = [primaryUri, ...closureUris.filter(u => u !== primaryUri).sort()];
		const own = isContact && await attempt(() => profilePicture(contactUris))
			|| await attempt(() => lucosImage(ordered));
		if (own) return { ...own, isPerson, related: null };
		if (!isContact) {
			const image = await attempt(() => wikimediaImage(ordered));
			if (image) return { ...image, isPerson, related: null };
		}
		if (types.has(TRACK)) {
			const cover = await attempt(() => albumOfTrack(closureUris));
			if (cover) return cover;
		}
		if (types.has(TRACK) || types.has(ALBUM)) {
			return attempt(() => artistOfWork(closureUris));
		}
		if (!isContact) {
			return attempt(() => containingPlaceImage(closureUris));
		}
		return null;
	}

	// Never rejects, and never holds the page up for longer than timeoutMs.  A
	// lookup which overruns carries on, so that its results are cached.
	return function chooseImage(primaryUri, closureUris) {
		let timer;
		const deadline = new Promise(resolve => timer = setTimeout(resolve, timeoutMs, null));
		return Promise.race([attempt(() => choose(primaryUri, closureUris)), deadline])
			.finally(() => clearTimeout(timer));
	};
}

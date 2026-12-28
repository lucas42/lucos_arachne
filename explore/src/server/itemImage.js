// Chooses at most one image for an item. In order of preference:
//   1. a lucOS image of the item itself (an artist's photo)
//   2. a Wikimedia image of the item itself
//   3. an image of something broader: a track or album's artist, or the nearest
//      containing place which has one
// Anyone in lucos_contacts only ever gets a lucOS image.

const CONTACTS_ORIGIN = 'https://contacts.l42.eu/';
const EOLAS_GRAPH = 'https://eolas.l42.eu/metadata/all/data/';
const DBPEDIA_PREFIX = 'http://dbpedia.org/resource/';
const STATIC_MEDIA_ARTISTS = 'https://staticmedia.l42.eu/artists/';
const MBID_PREFIX = 'https://musicbrainz.org/artist/';
const MBID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

const MUSIC_ARTIST = 'http://purl.org/ontology/mo/MusicArtist';
const PERSON = 'http://xmlns.com/foaf/0.1/Person';
const TRACK = 'http://purl.org/ontology/mo/Track';
const ALBUM = 'http://purl.org/ontology/mo/Record';

const PREFIXES = `
	PREFIX dcterms: <http://purl.org/dc/terms/>
	PREFIX eolas: <https://eolas.l42.eu/ontology/>
	PREFIX foaf: <http://xmlns.com/foaf/0.1/>
	PREFIX media: <https://media-api.l42.eu/ontology#>
	PREFIX owl: <http://www.w3.org/2002/07/owl#>
	PREFIX skos: <http://www.w3.org/2004/02/skos/core#>
`;

const values = uris => uris.map(u => `<${u}>`).join(' ');
const mbidFilter = `FILTER(STRSTARTS(STR(?mbid), "${MBID_PREFIX}"))`;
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
export function createImageChooser({ sparql, rawSparql, wikimedia, fetch = globalThis.fetch, timeoutMs = 2500 }) {

	// A source which fails shouldn't stop the next one being tried.
	async function attempt(source) {
		try {
			return await source();
		} catch (error) {
			console.error(`Image lookup failed: ${error.message} ${error.cause?.code ?? ''}`);
			return null;
		}
	}

	async function artistPhoto(mbidUri) {
		const mbid = mbidUri.slice(MBID_PREFIX.length);
		if (!MBID_PATTERN.test(mbid)) return null;
		const url = `${STATIC_MEDIA_ARTISTS}${mbid}.jpg`;
		// A missing photo is a 404 with a placeholder image as its body.
		const response = await fetch(url, { method: 'HEAD', signal: AbortSignal.timeout(2000) });
		return response.status === 200 ? { url, width: null, height: null, credit: null } : null;
	}

	// An artist's MusicBrainz ID is only held on their tracks. Only trust tracks
	// with no other maker, and only if they all agree.
	async function artistMbid(artistUri) {
		const rows = await sparql(`${PREFIXES}
			SELECT DISTINCT ?mbid WHERE {
				<${artistUri}> owl:sameAs* ?artist .
				?track foaf:maker ?artist ; dcterms:creator ?mbid .
				${mbidFilter}
				FILTER NOT EXISTS {
					?track foaf:maker ?other .
					FILTER NOT EXISTS { <${artistUri}> owl:sameAs* ?other }
				}
			} LIMIT 2
		`);
		return rows.length === 1 ? rows[0].mbid.value : null;
	}

	// The artist of a track, or of an album whose tracks are all by one artist.
	async function artistOfWork(closureUris) {
		const rows = await sparql(`${PREFIXES}
			SELECT ?track ?maker ?name ?mbid WHERE {
				{ VALUES ?track { ${values(closureUris)} } ?track a <${TRACK}> }
				UNION { VALUES ?album { ${values(closureUris)} } ?track media:onAlbum ?album }
				OPTIONAL { ?track foaf:maker ?maker . OPTIONAL { ?maker skos:prefLabel ?name . ${englishFilter('name')} } }
				OPTIONAL { ?track dcterms:creator ?mbid . ${mbidFilter} }
			}
		`);
		const makers = distinct(rows, 'maker');
		if (makers.length !== 1 || rows.some(r => !uriOf(r.maker))) return null;
		const mbids = distinct(rows, 'mbid');
		if (mbids.length > 1) return null;
		const mbid = mbids[0] ?? await artistMbid(makers[0]);
		const photo = mbid && await artistPhoto(mbid);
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
		const isContact = closureUris.some(u => u.startsWith(CONTACTS_ORIGIN));
		const isPerson = isContact || types.has(PERSON) || types.has(MUSIC_ARTIST);

		if (types.has(MUSIC_ARTIST)) {
			const photo = await attempt(async () => {
				const mbid = await artistMbid(primaryUri);
				return mbid && artistPhoto(mbid);
			});
			if (photo) return { ...photo, isPerson, related: null };
		}
		if (!isContact) {
			const ordered = [primaryUri, ...closureUris.filter(u => u !== primaryUri).sort()];
			const image = await attempt(() => wikimediaImage(ordered));
			if (image) return { ...image, isPerson, related: null };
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

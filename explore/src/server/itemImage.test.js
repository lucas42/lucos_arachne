import { test } from 'node:test';
import assert from 'node:assert';
import { createImageChooser } from './itemImage.js';

const TRACK = 'http://purl.org/ontology/mo/Track';
const ALBUM = 'http://purl.org/ontology/mo/Record';
const ARTIST = 'http://purl.org/ontology/mo/MusicArtist';
const MBID = 'https://musicbrainz.org/artist/0a1b2c3d-0000-0000-0000-000000000000';
const ITEM = 'https://eolas.l42.eu/metadata/place/1/';
const CONTACT = 'https://contacts.l42.eu/people/5';
const COUNTY = 'https://eolas.l42.eu/metadata/place/2/';
const COUNTRY = 'https://eolas.l42.eu/metadata/place/3/';

const u = value => ({ type: 'uri', value });

// A fake triplestore and image sources. `photo` is the artist photo's HTTP status.
function setup({ types = [], work = [], mbids = [MBID], places = [], links = {}, images = [], photo = 200, wikimedia, timeoutMs } = {}) {
	const calls = { wikimedia: [], fetch: [] };
	const chooser = createImageChooser({
		sparql: async query => {
			if (query.includes('?item a ?type')) return types.map(t => ({ type: u(t) }));
			if (query.includes('SELECT ?track ?maker')) return work;
			if (query.includes('SELECT DISTINCT ?mbid')) return mbids.map(m => ({ mbid: u(m) }));
			if (query.includes('eolas:containedIn ?place')) return places;
			if (query.includes('SELECT ?typeName')) {
				return places.filter(p => query.includes(`<type:${p.place.value}>`)).map(p => ({ typeName: u(p.typeName) }));
			}
			throw new Error(`Unexpected query ${query}`);
		},
		rawSparql: async query => Object.entries(links)
			.filter(([uri]) => query.includes(`<${uri}>`))
			.map(([uri, slug]) => ({ item: u(uri), link: u(`http://dbpedia.org/resource/${slug}`) })),
		wikimedia: wikimedia ?? (async titles => {
			calls.wikimedia.push(titles);
			const title = titles.find(t => images.includes(t));
			return title ? { title, image: { url: `https://upload.wikimedia.org/wikipedia/commons/${title}.jpg` } } : null;
		}),
		fetch: async url => {
			calls.fetch.push(url);
			return { status: photo };
		},
		timeoutMs,
	});
	return { calls, choose: (closure = [ITEM]) => chooser(closure[0], closure) };
}

const trackRow = (track, maker, mbid) => ({
	track: u(track), maker: u(maker), name: u('Steeleye Span'), ...(mbid ? { mbid: u(mbid) } : {}),
});
const placeRow = (place, name, type, higher) => ({
	place: u(place), name: u(name), type: u(`type:${place}`), typeName: type, ...(higher ? { higher: u(higher) } : {}),
});
const places = [placeRow(COUNTRY, 'England', 'Country'), placeRow(COUNTY, 'Lancashire', 'County', COUNTRY)];

test('an artist gets their own photo ahead of Wikimedia', async () => {
	const { choose, calls } = setup({ types: [ARTIST], links: { [ITEM]: 'A' }, images: ['A'] });
	const image = await choose();
	assert.strictEqual(image.url, `https://staticmedia.l42.eu/artists/${MBID.split('/').pop()}.jpg`);
	assert.strictEqual(image.related, null);
	assert.strictEqual(calls.wikimedia.length, 0);
});

test('a placeholder 404 is rejected, and Wikimedia is tried next', async () => {
	const { choose } = setup({ types: [ARTIST], photo: 404, links: { [ITEM]: 'A' }, images: ['A'] });
	const image = await choose();
	assert.match(image.url, /upload\.wikimedia\.org/);
	assert.strictEqual(image.isPerson, true);
});

test('no photo where an artist\'s tracks disagree on their MusicBrainz ID', async () => {
	const { choose, calls } = setup({ types: [ARTIST], mbids: [MBID, `${MBID}1`] });
	assert.strictEqual(await choose(), null);
	assert.strictEqual(calls.fetch.length, 0);
});

test('an item\'s own Wikimedia image beats its container\'s', async () => {
	const { choose } = setup({ places, links: { [ITEM]: 'Town', [COUNTY]: 'County' }, images: ['Town', 'County'] });
	const image = await choose();
	assert.match(image.url, /Town/);
	assert.strictEqual(image.related, null);
});

test('a place uses its nearest container with an image', async () => {
	const links = { [COUNTY]: 'Lancashire', [COUNTRY]: 'England' };
	const near = await setup({ places, links, images: ['Lancashire', 'England'] }).choose();
	assert.deepStrictEqual(near.related, { uri: COUNTY, name: 'Lancashire', relation: 'county' });
	const far = await setup({ places, links, images: ['England'] }).choose();
	assert.deepStrictEqual(far.related, { uri: COUNTRY, name: 'England', relation: 'country' });
});

for (const type of [TRACK, ALBUM]) {
	test(`a ${type.split('/').pop()} uses its artist's photo`, async () => {
		const { choose } = setup({ types: [type], work: [trackRow('t1', 'artist', MBID), trackRow('t2', 'artist')] });
		assert.deepStrictEqual((await choose()).related, { uri: 'artist', name: 'Steeleye Span', relation: 'artist' });
	});
}

test('a track without a MusicBrainz ID uses its artist\'s', async () => {
	const { choose } = setup({ types: [TRACK], work: [trackRow('t1', 'artist')] });
	assert.strictEqual((await choose()).related.relation, 'artist');
});

test('no photo for an album by more than one artist', async () => {
	const { choose } = setup({ types: [ALBUM], work: [trackRow('t1', 'a', MBID), trackRow('t2', 'b', MBID)] });
	assert.strictEqual(await choose(), null);
});

for (const photo of [200, 404]) {
	test(`a contact never triggers a Wikimedia request (photo status ${photo})`, async () => {
		for (const types of [[], [ARTIST]]) {
			const { choose, calls } = setup({ types, photo, places, links: { [ITEM]: 'A', [COUNTY]: 'B' }, images: ['A', 'B'] });
			await choose([ITEM, CONTACT]);
			assert.strictEqual(calls.wikimedia.length, 0);
		}
	});
}

test('literals in results are never treated as URIs', async () => {
	const literal = { type: 'literal', value: '> } injected' };
	const work = [{ track: u('t1'), maker: literal }];
	assert.strictEqual(await setup({ types: [TRACK], work }).choose(), null);
	assert.strictEqual(await setup({ places: [{ place: literal }] }).choose(), null);
});

test('a failing source doesn\'t stop the page or the next source', async () => {
	const wikimedia = async () => { throw new Error('boom'); };
	const { choose } = setup({ types: [TRACK], work: [trackRow('t1', 'artist', MBID)], links: { [ITEM]: 'A' }, wikimedia });
	assert.strictEqual((await choose()).related.relation, 'artist');
});

test('a slow source gives no image', async () => {
	const wikimedia = () => new Promise(resolve => setTimeout(resolve, 100, null));
	const { choose } = setup({ links: { [ITEM]: 'A' }, wikimedia, timeoutMs: 10 });
	assert.strictEqual(await choose(), null);
});

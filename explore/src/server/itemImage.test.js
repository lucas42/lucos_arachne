import { test } from 'node:test';
import assert from 'node:assert';
import { createImageChooser } from './itemImage.js';

const TRACK = 'http://purl.org/ontology/mo/Track';
const ALBUM = 'http://purl.org/ontology/mo/Record';
const ARTIST = 'http://purl.org/ontology/mo/MusicArtist';
const photoUrl = letter => `https://images.l42.eu/images/${letter.repeat(64)}`;
const photoPath = letter => `/explore/images/${letter.repeat(64)}`;
const ITEM = 'https://eolas.l42.eu/metadata/place/1/';
const CONTACT = 'https://contacts.l42.eu/people/5';
const COUNTY = 'https://eolas.l42.eu/metadata/place/2/';
const COUNTRY = 'https://eolas.l42.eu/metadata/place/3/';

const u = value => ({ type: 'uri', value });

// A fake triplestore and image sources. `depictions` maps URIs to their image URL.
function setup({ types = [], work = [], albums = [], depictions = {}, pictures = [], places = [], links = {}, images = [], wikimedia, timeoutMs } = {}) {
	const calls = { wikimedia: [] };
	const chooser = createImageChooser({
		sparql: async query => {
			if (query.includes('?item a ?type')) return types.map(t => ({ type: u(t) }));
			if (query.includes('foaf:depiction')) {
				return Object.entries(depictions)
					.filter(([uri]) => query.includes(`<${uri}>`))
					.map(([uri, image]) => ({ item: u(uri), image: u(image) }));
			}
			if (query.includes('SELECT ?album')) return albums.map(a => ({ album: u(a), name: u('Parcel of Rogues') }));
			if (query.includes('SELECT ?track ?maker')) return work;
			if (query.includes('eolas:containedIn ?place')) return places;
			if (query.includes('SELECT ?typeName')) {
				return places.filter(p => query.includes(`<type:${p.place.value}>`)).map(p => ({ typeName: u(p.typeName) }));
			}
			throw new Error(`Unexpected query ${query}`);
		},
		rawSparql: async query => {
			if (query.includes('foaf:depiction')) {
				assert.match(query, /GRAPH <https:\/\/photos\.l42\.eu\/people\/profile-pictures> \{ \?item foaf:depiction/);
				return pictures.map(image => ({ item: u(CONTACT), image: u(image) }));
			}
			return Object.entries(links)
				.filter(([uri]) => query.includes(`<${uri}>`))
				.map(([uri, slug]) => ({ item: u(uri), link: u(`http://dbpedia.org/resource/${slug}`) }));
		},
		wikimedia: wikimedia ?? (async titles => {
			calls.wikimedia.push(titles);
			const title = titles.find(t => images.includes(t));
			return title ? { title, image: { url: `https://upload.wikimedia.org/wikipedia/commons/${title}.jpg` } } : null;
		}),
		timeoutMs,
	});
	return { calls, choose: (closure = [ITEM]) => chooser(closure[0], closure) };
}

const trackRow = (track, maker) => ({ track: u(track), maker: u(maker), name: u('Steeleye Span') });
const placeRow = (place, name, type, higher) => ({
	place: u(place), name: u(name), type: u(`type:${place}`), typeName: type, ...(higher ? { higher: u(higher) } : {}),
});
const places = [placeRow(COUNTRY, 'England', 'Country'), placeRow(COUNTY, 'Lancashire', 'County', COUNTRY)];

test('an artist gets their own photo ahead of Wikimedia', async () => {
	const { choose, calls } = setup({ types: [ARTIST], depictions: { [ITEM]: photoUrl('a') }, links: { [ITEM]: 'A' }, images: ['A'] });
	const image = await choose();
	assert.strictEqual(image.url, photoPath('a'));
	assert.strictEqual(image.related, null);
	assert.strictEqual(image.isPerson, true);
	assert.strictEqual(calls.wikimedia.length, 0);
});

test('an image held anywhere else is ignored, and Wikimedia is tried next', async () => {
	const { choose } = setup({ types: [ARTIST], depictions: { [ITEM]: 'https://example.com/photo.jpg' }, links: { [ITEM]: 'A' }, images: ['A'] });
	assert.match((await choose()).url, /upload\.wikimedia\.org/);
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

const oneArtist = [trackRow('t1', 'artist'), trackRow('t2', 'artist')];
const all = { [ITEM]: photoUrl('a'), album: photoUrl('b'), artist: photoUrl('c') };
const without = (...uris) => Object.fromEntries(Object.entries(all).filter(([uri]) => !uris.includes(uri)));

test('a track uses its own image, then its album\'s, then its artist\'s', async () => {
	const choose = depictions => setup({ types: [TRACK], albums: ['album'], work: oneArtist, depictions }).choose();
	assert.strictEqual((await choose(all)).url, photoPath('a'));
	const cover = await choose(without(ITEM));
	assert.strictEqual(cover.url, photoPath('b'));
	assert.strictEqual(cover.isPerson, false);
	assert.deepStrictEqual(cover.related, { uri: 'album', name: 'Parcel of Rogues', relation: 'album' });
	const artist = await choose(without(ITEM, 'album'));
	assert.strictEqual(artist.url, photoPath('c'));
	assert.deepStrictEqual(artist.related, { uri: 'artist', name: 'Steeleye Span', relation: 'artist' });
	assert.strictEqual(await choose(without(ITEM, 'album', 'artist')), null);
});

test('an album uses its own image, then its artist\'s', async () => {
	const choose = depictions => setup({ types: [ALBUM], work: oneArtist, depictions }).choose();
	assert.strictEqual((await choose(all)).url, photoPath('a'));
	assert.strictEqual((await choose(without(ITEM))).related.relation, 'artist');
});

test('a track\'s own Wikimedia image beats its album\'s', async () => {
	const { choose } = setup({ types: [TRACK], albums: ['album'], depictions: { album: photoUrl('b') }, links: { [ITEM]: 'A' }, images: ['A'] });
	assert.match((await choose()).url, /upload\.wikimedia\.org/);
});

test('a track on two albums uses neither cover', async () => {
	const depictions = { album: photoUrl('b'), other: photoUrl('d') };
	assert.strictEqual(await setup({ types: [TRACK], albums: ['album', 'other'], depictions }).choose(), null);
});

test('no photo for an album by more than one artist', async () => {
	const { choose } = setup({ types: [ALBUM], work: [trackRow('t1', 'a'), trackRow('t2', 'b')], depictions: { a: photoUrl('a'), b: photoUrl('b') } });
	assert.strictEqual(await choose(), null);
});

test('a contact never triggers a Wikimedia request', async () => {
	for (const depictions of [{}, { [ITEM]: photoUrl('a') }]) {
		for (const types of [[], [ARTIST]]) {
			const { choose, calls } = setup({ types, depictions, places, links: { [ITEM]: 'A', [COUNTY]: 'B' }, images: ['A', 'B'] });
			await choose([ITEM, CONTACT]);
			assert.strictEqual(calls.wikimedia.length, 0);
		}
	}
});

test('literals in results are never treated as URIs', async () => {
	const literal = { type: 'literal', value: '> } injected' };
	const work = [{ track: u('t1'), maker: literal }];
	assert.strictEqual(await setup({ types: [TRACK], work }).choose(), null);
	assert.strictEqual(await setup({ places: [{ place: literal }] }).choose(), null);
});

test('a failing source doesn\'t stop the page or the next source', async () => {
	const wikimedia = async () => { throw new Error('boom'); };
	const { choose } = setup({ types: [TRACK], work: [trackRow('t1', 'artist')], depictions: { artist: photoUrl('c') }, links: { [ITEM]: 'A' }, wikimedia });
	assert.strictEqual((await choose()).related.relation, 'artist');
});

test('a slow source gives no image', async () => {
	const wikimedia = () => new Promise(resolve => setTimeout(resolve, 100, null));
	const { choose } = setup({ links: { [ITEM]: 'A' }, wikimedia, timeoutMs: 10 });
	assert.strictEqual(await choose(), null);
});

const PROFILE_PICTURE = 'https://photos.l42.eu/people/by-contact/5/profile-picture';

test('a contact\'s profile picture is the first choice', async () => {
	const { choose, calls } = setup({ types: [ARTIST], depictions: { [ITEM]: photoUrl('a') }, pictures: [PROFILE_PICTURE], links: { [ITEM]: 'A' }, images: ['A'] });
	const image = await choose([ITEM, CONTACT]);
	assert.strictEqual(image.url, PROFILE_PICTURE);
	assert.strictEqual(image.isPerson, true);
	assert.strictEqual(image.related, null);
	assert.strictEqual(calls.wikimedia.length, 0);
});

test('a picture at any other address is ignored', async () => {
	for (const picture of [
		'http://photos.l42.eu/people/by-contact/5/profile-picture',
		'https://photos.l42.eu.example.com/people/by-contact/5/profile-picture',
		'https://example.com/people/by-contact/5/profile-picture',
		'https://photos.l42.eu:444/people/by-contact/5/profile-picture',
		'https://photos.l42.eu/people/by-contact/abc/profile-picture',
		'https://photos.l42.eu/people/by-contact/5/profile-picture?x=1',
		'https://photos.l42.eu/people/by-contact/5/../profile-picture',
	]) {
		const { choose, calls } = setup({ pictures: [picture], links: { [CONTACT]: 'A' }, images: ['A'] });
		assert.strictEqual(await choose([CONTACT]), null, picture);
		assert.strictEqual(calls.wikimedia.length, 0);
	}
});

import { test } from 'node:test';
import assert from 'node:assert';
import { createWikimediaLookup, commonsImageUrl, toPlainText } from './wikimedia.js';

const GOOD_URL = 'https://thumb.wikimedia.org/wikipedia/commons/thumb/a.jpg';

function fakeFetch({ thumburl = GOOD_URL, licence = 'CC BY-SA 3.0' } = {}) {
	const calls = [];
	const fetch = async url => {
		calls.push(new URL(url));
		const { host } = new URL(url);
		const data = {
			'en.wikipedia.org': { query: {
				normalized: [{ from: 'some_place', to: 'Some place' }],
				redirects: [{ from: 'Some place', to: 'Real place' }],
				pages: [{ title: 'Real place', pageprops: { wikibase_item: 'Q1' } }],
			} },
			'www.wikidata.org': { entities: { Q1: { claims: { P18: [
				{ rank: 'deprecated', mainsnak: { datavalue: { value: 'Old.jpg' } } },
				{ rank: 'normal', mainsnak: { datavalue: { value: 'A_b.jpg' } } },
			] } } } },
			'commons.wikimedia.org': { query: {
				normalized: [{ from: 'File:A_b.jpg', to: 'File:A b.jpg' }],
				pages: [{ title: 'File:A b.jpg', imageinfo: [{
					thumburl, thumbwidth: 480, thumbheight: 360,
					descriptionurl: 'https://commons.wikimedia.org/wiki/File:A_b.jpg',
					extmetadata: {
						Artist: { value: '<a href="//x">Tom &amp; Jerry</a>' },
						...(licence ? { LicenseShortName: { value: licence } } : {}),
						LicenseUrl: { value: 'javascript:alert(1)' },
					},
				}] }],
			} },
		}[host];
		return { ok: true, json: async () => data };
	};
	return { fetch, calls };
}

test('follows a title through to a credited Commons image, then caches it', async () => {
	const { fetch, calls } = fakeFetch();
	const lookup = createWikimediaLookup({ fetch });
	const found = await lookup(['some_place']);
	assert.deepStrictEqual(found, { title: 'some_place', image: {
		url: GOOD_URL, width: 480, height: 360,
		credit: { author: 'Tom & Jerry', licence: 'CC BY-SA 3.0', licenceUrl: null, sourcePage: 'https://commons.wikimedia.org/wiki/File:A_b.jpg' },
	} });
	assert.strictEqual(calls[2].searchParams.get('titles'), 'File:A_b.jpg');
	await lookup(['some_place']);
	assert.strictEqual(calls.length, 3);
});

test('no image without a licence', async () => {
	assert.strictEqual(await createWikimediaLookup(fakeFetch({ licence: '' }))(['some_place']), null);
});

test('rejects image URLs on any other host or path', async () => {
	for (const url of [
		'http://upload.wikimedia.org/wikipedia/commons/a.jpg',
		'https://upload.wikimedia.org/wikipedia/en/a.jpg',
		'https://upload.wikimedia.org.evil.example/wikipedia/commons/a.jpg',
		'https://upload.wikimedia.org@evil.example/wikipedia/commons/a.jpg',
		'https://upload.wikimedia.org/wikipedia/commons/../en/a.jpg',
		undefined,
	]) assert.strictEqual(commonsImageUrl(url), null, String(url));
	assert.strictEqual(await createWikimediaLookup(fakeFetch({ thumburl: 'https://evil.example/a.jpg' }))(['some_place']), null);
});

test('reduces HTML to plain text', () => {
	assert.strictEqual(toPlainText('<style>.a{}</style><p>A &lt;b&gt;\n  &#233;</p>'), 'A <b> é');
	assert.strictEqual(toPlainText('Unknown author<span style="display: none;">Unknown author</span>'), 'Unknown author');
	assert.strictEqual(toPlainText('<div style="display:none"><b>a</b><br>b</div>c<br/>d'), 'c d');
});

// One title whose Wikidata entry has these claims, with every Commons file showable except those listed
function claimsFetch(claims, unshowable = [], pageprops = { wikibase_item: 'Q1' }) {
	const requested = [];
	const claim = (value, rank = 'normal') => ({ rank, mainsnak: { datavalue: { value } } });
	const fetch = async url => {
		const { host, searchParams } = new URL(url);
		if (host === 'en.wikipedia.org') return { ok: true, json: async () => ({ query: { pages: [{ title: 'Place', pageprops }] } }) };
		if (host === 'www.wikidata.org') return { ok: true, json: async () => ({ entities: { Q1: { claims:
			Object.fromEntries(Object.entries(claims).map(([property, file]) => [property, [claim(file)]])),
		} } }) };
		const title = searchParams.get('titles');
		requested.push(title);
		return { ok: true, json: async () => ({ query: { pages: [{ title, imageinfo: [{
			thumburl: `https://upload.wikimedia.org/wikipedia/commons/${title.slice(5)}`,
			extmetadata: unshowable.includes(title) ? {} : { LicenseShortName: { value: 'CC0' } },
		}] }] } }) };
	};
	return { fetch, requested };
}

const chosenFile = async fake => (await createWikimediaLookup(fake)(['Place']))?.image.url.split('/').pop() ?? null;
const ALL_CLAIMS = { P41: 'flag.svg', P242: 'map.svg', P18: 'photo.jpg', P94: 'arms.svg', P948: 'banner.jpg' };

test('prefers the general image, then the locator map, then the flag', async () => {
	assert.strictEqual(await chosenFile(claimsFetch(ALL_CLAIMS)), 'photo.jpg');
	const { P18, ...noPhoto } = ALL_CLAIMS;
	assert.strictEqual(await chosenFile(claimsFetch(noPhoto)), 'map.svg');
	assert.strictEqual(await chosenFile(claimsFetch({ P41: 'flag.svg' })), 'flag.svg');
	assert.strictEqual(await chosenFile(claimsFetch({ P94: 'arms.svg', P948: 'banner.jpg' })), null);
});

test('moves on to the next field when a file can\'t be shown', async () => {
	const fake = claimsFetch(ALL_CLAIMS, ['File:photo.jpg', 'File:map.svg']);
	assert.strictEqual(await chosenFile(fake), 'flag.svg');
	assert.deepStrictEqual(fake.requested, ['File:photo.jpg', 'File:map.svg', 'File:flag.svg']);
	assert.strictEqual(await chosenFile(claimsFetch({ P18: 'photo.jpg' }, ['File:photo.jpg'])), null);
});

const withMainImage = { wikibase_item: 'Q1', page_image_free: 'main.jpg' };

test('falls back to the article\'s free main image', async () => {
	assert.strictEqual(await chosenFile(claimsFetch({}, [], withMainImage)), 'main.jpg');
	assert.strictEqual(await chosenFile(claimsFetch(ALL_CLAIMS, ['File:photo.jpg', 'File:map.svg', 'File:flag.svg'], withMainImage)), 'main.jpg');
});

test('prefers Wikidata\'s images to the main image', async () => {
	assert.strictEqual(await chosenFile(claimsFetch({ P41: 'flag.svg' }, [], withMainImage)), 'flag.svg');
});

test('uses the main image of an article with no Wikidata entry', async () => {
	assert.strictEqual(await chosenFile(claimsFetch({}, [], { page_image_free: 'main.jpg' })), 'main.jpg');
});

test('no image when the main image isn\'t on Commons', async () => {
	const { fetch } = claimsFetch({}, [], withMainImage);
	const notOnCommons = async url => new URL(url).host === 'commons.wikimedia.org'
		? { ok: true, json: async () => ({ query: { pages: [{ title: 'File:main.jpg', missing: true }] } }) }
		: fetch(url);
	assert.strictEqual(await chosenFile({ fetch: notOnCommons }), null);
});

test('never uses a non-free main image', async () => {
	const fake = claimsFetch({}, [], { wikibase_item: 'Q1', page_image: 'fair-use.jpg' });
	assert.strictEqual(await chosenFile(fake), null);
	assert.deepStrictEqual(fake.requested, []);
});

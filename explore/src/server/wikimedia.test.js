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

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import ejs from 'ejs';
import { itemCategories, collectUris } from './itemCategories.js';

const literal = value => ({ type: 'literal', value });
const row = (uri, label) => ({ uri: literal(uri), label: literal(label) });
const view = name => fileURLToPath(new URL(`../views/${name}.ejs`, import.meta.url));

test('collects every item URI, including nested ones, and skips unsafe ones', () => {
	const data = {
		p: { values: [{ uri: 'urn:a', also: [{ uri: 'urn:b' }] }, { inlinePredicates: { q: { values: [{ uri: 'urn:c' }] } } }] },
		image: { related: { uri: 'urn:d' } },
		bad: { uri: 'urn:x> } SELECT' },
	};
	assert.deepEqual([...collectUris(data)], ['urn:a', 'urn:b', 'urn:c', 'urn:d']);
});

test('makes one query, taking the alphabetically first category', async () => {
	const queries = [];
	const categories = await itemCategories([{ uri: 'urn:a' }, { uri: 'urn:b' }], async query => {
		queries.push(query);
		return [row('urn:a', 'Temporal'), row('urn:a', 'Musical')];
	});
	assert.equal(queries.length, 1);
	assert.match(queries[0], /VALUES \?uri \{ <urn:a> <urn:b> \}/);
	assert.deepEqual([...categories], [['urn:a', 'Musical']]);
});

test('carries on without colours if the lookup fails, and skips it with nothing to look up', async t => {
	t.mock.method(console, 'error', () => {});
	assert.equal((await itemCategories({ uri: 'urn:a' }, async () => { throw new Error('down'); })).size, 0);
	assert.equal((await itemCategories({}, () => assert.fail('queried'))).size, 0);
});

test('shows categorised links as chips, separated by spaces only when all are', async () => {
	const categories = new Map([['urn:a', 'Musical'], ['urn:b', 'Temporal']]);
	const render = values => ejs.renderFile(view('partials/values'), { values, categories });
	const chips = await render([{ uri: 'urn:a', label: 'A' }, { uri: 'urn:b', label: 'B' }]);
	assert.equal(chips, '<a href="/explore/item?uri=urn%3Aa" class="chip" data-category="Musical">A</a> <a href="/explore/item?uri=urn%3Ab" class="chip" data-category="Temporal">B</a>');
	const mixed = await render([{ uri: 'urn:a', label: 'A' }, { uri: 'urn:none', label: 'N' }]);
	assert.match(mixed, /<\/a>, <a href="\/explore\/item\?uri=urn%3Anone">N<\/a>$/);
});

test('leaves the related item in an image caption as an ordinary link', async () => {
	const image = { url: '/i', related: { uri: 'urn:a', name: 'A', relation: 'album' } };
	const html = await ejs.renderFile(view('partials/image'), { image, prefLabel: 'P', categories: new Map([['urn:a', 'Musical']]) });
	assert.match(html, /<a href="\/explore\/item\?uri=urn%3Aa">A<\/a>/);
});

test('shows categorised search results as chips, with the category as hidden text', async () => {
	const hits = [{ document: { id: 'urn:a', category: 'Musical' }, displayLabel: 'A' }, { document: { id: 'urn:b' }, displayLabel: 'B' }];
	const html = await ejs.renderFile(view('search'), { hits, found: 2, page: 1, request_params: { q: 'x', per_page: 30 }, aithneOrigin: '' });
	assert.ok(html.includes('<li><a href="/explore/item?uri=urn%3Aa" class="chip" data-category="Musical">A</a><span class="visually-hidden">, Musical</span></li>'));
	assert.ok(html.includes('<li><a href="/explore/item?uri=urn%3Ab">B</a></li>'));
});

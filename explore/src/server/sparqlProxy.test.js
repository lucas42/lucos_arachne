import { test, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import express from 'express';
import { sparqlProxy } from './sparqlProxy.js';

const realFetch = globalThis.fetch;
afterEach(() => mock.restoreAll());

// Sends a request through the proxy, with the triplestore replaced by a stub
async function send(path, options) {
	const upstream = [];
	mock.method(globalThis, 'fetch', async (url, opts) => {
		upstream.push({ url, ...opts });
		return new Response('results', { status: 200, headers: { 'content-type': 'text/turtle' } });
	});
	process.env.KEY_LUCOS_ARACHNE = 'secret';
	const app = express();
	app.all('/sparql', express.urlencoded({ extended: false }), sparqlProxy);
	const server = app.listen(0);
	try {
		const response = await realFetch(`http://127.0.0.1:${server.address().port}${path}`, options);
		return { response, body: await response.text(), upstream };
	} finally {
		server.close();
	}
}

const sameOrigin = { 'sec-fetch-site': 'same-origin', 'content-type': 'application/x-www-form-urlencoded' };

test('forwards only query parameters, to the read-only endpoint', async () => {
	const { response, body, upstream } = await send('/sparql', {
		method: 'POST',
		headers: { ...sameOrigin, accept: 'text/turtle' },
		body: 'query=ASK%20%7B%7D&update=DROP%20ALL&named-graph-uri=a&named-graph-uri=b',
	});
	assert.equal(response.status, 200);
	assert.equal(body, 'results');
	assert.match(response.headers.get('content-type'), /^text\/turtle/);
	assert.equal(response.headers.get('x-content-type-options'), 'nosniff');
	assert.equal(upstream[0].url, 'http://triplestore:3030/arachne/sparql');
	assert.equal(upstream[0].body, 'query=ASK+%7B%7D&named-graph-uri=a&named-graph-uri=b');
	assert.equal(upstream[0].headers.accept, 'text/turtle');
	assert.equal(upstream[0].headers.authorization, `Basic ${Buffer.from('lucos_arachne:secret').toString('base64')}`);
});

test('accepts GET queries', async () => {
	const { upstream } = await send('/sparql?query=ASK%20%7B%7D', { headers: sameOrigin });
	assert.equal(upstream[0].body, 'query=ASK+%7B%7D');
});

for (const site of ['cross-site', 'same-site', 'none', undefined]) {
	test(`rejects requests with Sec-Fetch-Site ${site}`, async () => {
		const { response, upstream } = await send('/sparql?query=ASK%20%7B%7D', { headers: site ? { 'sec-fetch-site': site } : {} });
		assert.equal(response.status, 403);
		assert.equal(upstream.length, 0);
	});
}

test('a client disconnecting mid-result does not reach the error handler', async () => {
	let cancelled;
	const upstreamCancelled = new Promise(resolve => cancelled = resolve);
	mock.method(globalThis, 'fetch', async () => new Response(new ReadableStream({
		start: controller => controller.enqueue(new TextEncoder().encode('first chunk')),
		cancel: () => cancelled(),
	})));
	mock.method(console, 'warn', () => {});
	const errors = [];
	const app = express();
	let handled;
	const finished = new Promise(resolve => handled = resolve);
	app.get('/sparql', (req, res, next) => sparqlProxy(req, res).then(handled, next));
	app.use((error, req, res, next) => { errors.push(error); handled(); });
	const server = app.listen(0);
	try {
		const controller = new AbortController();
		const response = await realFetch(`http://127.0.0.1:${server.address().port}/sparql`, { headers: sameOrigin, signal: controller.signal });
		await response.body.getReader().read();
		controller.abort();
		await Promise.all([finished, upstreamCancelled]);
		assert.deepEqual(errors, []);
	} finally {
		server.close();
	}
});

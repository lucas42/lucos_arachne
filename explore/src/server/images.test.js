import { test, beforeEach } from 'node:test';
import assert from 'node:assert';
import { createImageProxy, imagePath } from './images.js';

const ID = 'a'.repeat(64);

beforeEach(() => Object.assign(process.env, { SYSTEM: 'lucos_arachne', ENVIRONMENT: 'testing', KEY_LUCOS_IMAGES: 'testkey' }));

function fakeResponse() {
	const res = { headers: {}, statusCode: 200, body: null };
	res.set = headers => Object.assign(res.headers, headers);
	res.sendStatus = status => { res.statusCode = status; };
	res.send = body => { res.body = body; };
	return res;
}

async function request(id, upstream = () => new Response('pixels', { headers: { 'content-type': 'image/jpeg' } })) {
	const calls = [];
	const res = fakeResponse();
	await createImageProxy({ fetch: async (url, options) => { calls.push({ url, options }); return upstream(); } })({ params: { id } }, res);
	return { res, calls };
}

test('only lucos_images URLs get a path', () => {
	assert.strictEqual(imagePath(`https://images.l42.eu/images/${ID}`), `/explore/images/${ID}`);
	for (const url of [
		`http://images.l42.eu/images/${ID}`,
		`https://images.l42.eu.example.com/images/${ID}`,
		`https://images.l42.eu@example.com/images/${ID}`,
		`https://images.l42.eu:8443/images/${ID}`,
		`https://example.com/images/${ID}`,
		`https://images.l42.eu/images/${ID}?x=1`,
		`https://images.l42.eu/images/${ID.toUpperCase()}`,
		'https://images.l42.eu/images/../secret',
	]) {
		assert.strictEqual(imagePath(url), null, url);
	}
});

test('an image is fetched with this system\'s credential and cached privately', async () => {
	const { res, calls } = await request(ID);
	assert.strictEqual(calls[0].url, `https://images.l42.eu/images/${ID}`);
	assert.strictEqual(calls[0].options.redirect, 'manual');
	assert.strictEqual(calls[0].options.headers.Authorization, `Basic ${Buffer.from('lucos_arachne-testing:testkey').toString('base64')}`);
	assert.strictEqual(res.body.toString(), 'pixels');
	assert.strictEqual(res.headers['Content-Type'], 'image/jpeg');
	assert.match(res.headers['Cache-Control'], /^private,/);
	assert.strictEqual(res.headers['X-Content-Type-Options'], 'nosniff');
});

test('anything but a 64 character lowercase hex ID is refused without a fetch', async () => {
	for (const id of ['a'.repeat(63), 'a'.repeat(65), 'A'.repeat(64), 'g'.repeat(64), '..', `${ID}\n`]) {
		const { res, calls } = await request(id);
		assert.strictEqual(res.statusCode, 404);
		assert.strictEqual(calls.length, 0);
	}
});

test('redirects, errors and other types of content aren\'t passed on', async () => {
	for (const [upstream, expected] of [
		[() => new Response(null, { status: 302, headers: { location: 'https://example.com/' } }), 502],
		[() => new Response('no', { status: 404 }), 404],
		[() => new Response('no', { status: 401 }), 502],
		[() => new Response('<html>', { headers: { 'content-type': 'text/html' } }), 502],
		[() => { throw new Error('unreachable'); }, 502],
	]) {
		const { res, calls } = await request(ID, upstream);
		assert.strictEqual(res.statusCode, expected);
		assert.strictEqual(calls.length, 1);
		assert.strictEqual(res.body, null);
		assert.strictEqual(res.headers['Cache-Control'], 'private, no-store');
		assert.strictEqual(res.headers['X-Content-Type-Options'], 'nosniff');
	}
});

import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';

const SPARQL_ENDPOINT = 'http://triplestore:3030/arachne/sparql';
const FORWARDED_PARAMS = ['query', 'default-graph-uri', 'named-graph-uri'];

export async function sparqlProxy(req, res) {
	// The session cookie alone would let another site send queries as the user
	if (req.get('sec-fetch-site') !== 'same-origin') {
		res.status(403).type('text').send('Queries are only accepted from the SPARQL Explorer page');
		return;
	}

	const source = (req.method === 'POST' ? req.body : req.query) ?? {};
	const params = new URLSearchParams();
	for (const name of FORWARDED_PARAMS) {
		for (const value of [source[name] ?? []].flat()) params.append(name, value);
	}

	const response = await fetch(SPARQL_ENDPOINT, {
		method: 'POST',
		headers: {
			'authorization': `Basic ${Buffer.from(`lucos_arachne:${process.env.KEY_LUCOS_ARACHNE}`).toString('base64')}`,
			'accept': req.get('accept') ?? '*/*',
			'content-type': 'application/x-www-form-urlencoded',
		},
		body: params.toString(),
		signal: AbortSignal.timeout(60000),
	});
	res.status(response.status);
	const contentType = response.headers.get('content-type');
	if (contentType) res.set('content-type', contentType);
	res.set('x-content-type-options', 'nosniff');
	if (!response.body) return res.end();
	try {
		await pipeline(Readable.fromWeb(response.body), res);
	} catch (error) {
		// Headers are already sent, so the only option is to drop the connection
		console.warn('SPARQL response not completed:', error.message);
		res.destroy();
	}
}

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';
import { trackArtists, withoutOwnArtist } from './trackArtists.js';

const ejs = createRequire(import.meta.url)('ejs');
const rows = pairs => async () => pairs.map(([track, artist]) => ({ track: { value: track }, ...(artist && { artist: { value: `urn:${artist}` }, label: { value: artist } }) }));
const data = [{ uri: 'urn:one' }, { uri: 'urn:two' }];

test('gives each track its artists, in name order', async () => {
	const artists = await trackArtists(data, [], rows([['urn:one', 'Cy'], ['urn:one', 'Al'], ['urn:one', 'Bo']]));
	assert.deepEqual(artists.get('urn:one').artists.map(artist => artist.label), ['Al', 'Bo', 'Cy']);
	assert.equal(artists.has('urn:two'), false);
});

test('leaves out the artist whose page it is, unless there are others', async () => {
	const artists = await trackArtists(data, ['urn:Al'], rows([['urn:one', 'Al'], ['urn:two', 'Al'], ['urn:two', 'Bo']]));
	assert.deepEqual(artists.get('urn:one'), { artists: [], names: ['Al'] });
	assert.equal(artists.get('urn:two').artists.length, 2);
});

test('shows the list without artists if the lookup fails', async () => {
	assert.equal((await trackArtists(data, [], async () => { throw new Error('down'); })).size, 0);
});

test('reads "by A, B and C" after a track', async () => {
	const artists = await trackArtists(data, [], rows([['urn:one', 'Al'], ['urn:one', 'Bo'], ['urn:one', 'Cy']]));
	const html = await ejs.renderFile(fileURLToPath(new URL('../views/partials/list-value.ejs', import.meta.url)), { value: { uri: 'urn:one', label: 'Song (al)' }, tracks: artists, withoutOwnArtist, categories: new Map([['urn:one', 'Musical'], ['urn:Al', 'Person']]) });
	const link = (uri, label) => `<a href="/explore/item?uri=${encodeURIComponent(uri)}">${label}</a>`;
	assert.equal(html, `${link('urn:one', 'Song')} by ${link('urn:Al', 'Al')}, ${link('urn:Bo', 'Bo')} and ${link('urn:Cy', 'Cy')}`);
});

test('hides brackets only when they name the track\'s own artists', () => {
	assert.equal(withoutOwnArtist('Song (The Band)', ['The Band']), 'Song');
	assert.equal(withoutOwnArtist('Song (Al and Bo)', ['Al', 'Bo']), 'Song');
	assert.equal(withoutOwnArtist('Song (Live) (Bo)', ['Al', 'Bo']), 'Song (Live)');
	for (const title of ['Song (Live)', 'Song (The Band Cover)', '(The Band)', 'Song The Band']) {
		assert.equal(withoutOwnArtist(title, ['The Band']), title);
	}
});

test('counts a track with no artist as a track, so it gets no chip', async () => {
	const tracks = await trackArtists(data, [], rows([['urn:one', null]]));
	const html = await ejs.renderFile(fileURLToPath(new URL('../views/partials/list-value.ejs', import.meta.url)), { value: { uri: 'urn:one', label: 'Song' }, tracks, withoutOwnArtist, categories: new Map([['urn:one', 'Musical']]) });
	assert.equal(html, '<a href="/explore/item?uri=urn%3Aone">Song</a>');
});

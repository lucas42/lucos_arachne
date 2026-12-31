import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readdirSync, readFileSync } from 'node:fs';
import { splitText, translateLinks, MAX_TEXT, MAX_ENCODED } from './translateLinks.js';
import { buildTrackPage } from './trackPage.js';

const check = (parts) => parts.forEach(part => {
	assert.ok(part.length <= MAX_TEXT);
	assert.ok(encodeURIComponent(part).length <= MAX_ENCODED);
});

test('one link carries short lyrics whole', () => {
	const [link, ...rest] = translateLinks('Une ligne\r\nUne autre & la fin');
	assert.equal(rest.length, 0);
	assert.equal(link.label, 'Translate');
	assert.equal(link.title, 'Translate lyrics with Google (opens in a new tab)');
	assert.equal(new URL(link.href).searchParams.get('text'), 'Une ligne\nUne autre & la fin');
});

test('splits long lyrics between lines, losing none', () => {
	for (const line of ['la petite maison', '小さな家は今朝とてもきれいです']) {
		const text = Array(700).fill(line).join('\n');
		const parts = splitText(text);
		assert.ok(parts.length > 1);
		check(parts);
		assert.equal(parts.join('\n'), text);
	}
	const [first] = translateLinks(Array(700).fill('la petite maison').join('\n'));
	assert.equal(first.label, 'Part 1');
	assert.match(first.title, /^Part 1 of 3: translate lyrics/);
});

test('splits a line which is too long by itself', () => {
	const spaced = splitText(Array(1500).fill('maison').join(' '));
	check(spaced);
	assert.equal(spaced.join(' '), Array(1500).fill('maison').join(' '));
	const unspaced = splitText('🎵'.repeat(4000));
	check(unspaced);
	assert.equal(unspaced.join(''), '🎵'.repeat(4000));
});

test('offers translation unless the track is only in English', () => {
	const predicate = values => ({ label: 'x', values, truncated: false });
	const links = codes => buildTrackPage({
		'http://purl.org/ontology/mo/lyrics': predicate([{ label: 'Some words' }]),
		...(codes.length ? { 'https://media-api.l42.eu/ontology#trackLanguage': predicate(codes.map(code => ({ uri: `https://eolas.l42.eu/metadata/language/${code}/`, label: code }))) } : {}),
	}, []).translateLinks.length;
	assert.deepEqual([[], ['fr'], ['en', 'ga'], ['en']].map(links), [1, 1, 1, 0]);
});

test('every page asks not to be translated', () => {
	const views = new URL('../views/', import.meta.url);
	for (const file of readdirSync(views).filter(name => name.endsWith('.ejs'))) {
		const source = readFileSync(new URL(file, views), 'utf8');
		assert.match(source, /<html[^>]* translate="no"/, file);
		assert.ok(source.includes('<meta name="google" content="notranslate"') || source.includes("include('partials/head')"), file);
	}
	assert.match(readFileSync(new URL('partials/head.ejs', views), 'utf8'), /<meta name="google" content="notranslate"/);
});

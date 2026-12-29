import { test } from 'node:test';
import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import ejs from 'ejs';
import { chooseTemplate } from './templates.js';
import { buildTrackPage, formatDuration, formatDate, formatRating } from './trackPage.js';
import { processBindings } from './processBindings.js';

const MO = 'http://purl.org/ontology/mo/';
const MEDIA = 'https://media-api.l42.eu/ontology#';
const DCTERMS = 'http://purl.org/dc/terms/';
const TRACK = { uri: `${MO}Track`, label: 'Track' };

const literal = label => ({ label });
const entity = (uri, label = uri) => ({ uri, label });
const predicate = (values, extra = {}) => ({ label: 'Label', values, truncated: false, ...extra });
const language = code => entity(`https://eolas.l42.eu/metadata/language/${code}/`, code);
const render = (predicates, typeEntries = [TRACK]) => ejs.renderFile(
	fileURLToPath(new URL('../views/track.ejs', import.meta.url)),
	{ uri: 'https://example.com/1', prefLabel: 'A Song', category: null, closureLinks: [], wikipediaLink: null, image: null, aithneOrigin: '', track: buildTrackPage(predicates, typeEntries) },
);

test('chooses the track template by type URI', () => {
	const { typeEntries } = processBindings([{
		predicate: { type: 'uri', value: 'http://www.w3.org/1999/02/22-rdf-syntax-ns#type' },
		object: { type: 'uri', value: `${MO}Track` },
	}]);
	assert.equal(chooseTemplate(typeEntries), 'track');
	assert.equal(chooseTemplate([{ uri: `${MO}Record`, label: 'Album' }]), 'item');
	assert.equal(chooseTemplate([]), 'item');
});

test('formats durations', () => {
	assert.equal(formatDuration('PT4M43S'), '4:43');
	assert.equal(formatDuration('PT230S'), '3:50');
	assert.equal(formatDuration('PT1H2M5S'), '1:02:05');
	assert.equal(formatDuration('PT3725S'), '1:02:05');
	assert.equal(formatDuration('PT'), 'PT');
	assert.equal(formatDuration('ages'), 'ages');
});

test('formats dates without moving them between time zones', () => {
	assert.equal(formatDate('2024-06-01T23:59:59Z'), '1 June 2024');
	assert.equal(formatDate('2024-06-01T00:00:00'), '1 June 2024');
	assert.equal(formatDate('2024-02-30'), null);
	assert.equal(formatDate('yesterday'), null);
});

test('formats ratings', () => {
	assert.equal(formatRating('7'), '7 out of 10');
	assert.equal(formatRating('6.5'), '6.5 out of 10');
	assert.equal(formatRating('great'), 'great');
});

test('groups fields, in order', () => {
	const page = buildTrackPage({
		[`${MEDIA}dateAdded`]: predicate([literal('2024-06-01T10:49:48Z')]),
		[`${MO}composer`]: predicate([entity('urn:composer')]),
		'http://xmlns.com/foaf/0.1/maker': predicate([entity('urn:artist')]),
		'http://xmlns.com/foaf/0.1/depiction': predicate([entity('urn:image')]),
		[`${DCTERMS}identifier`]: predicate([literal('https://files.example/a.mp3'), entity('https://musicbrainz.org/recording/r')]),
		[`${DCTERMS}creator`]: predicate([entity('https://musicbrainz.org/artist/a'), entity('urn:someone')]),
		'urn:unknown': predicate([literal('x')]),
	}, [TRACK, { uri: 'urn:type', label: 'Jig' }]);
	assert.deepEqual(page.artists, [entity('urn:artist')]);
	assert.deepEqual(page.facts.map(row => row.label), ['Composer', 'Added', 'Type']);
	assert.deepEqual(page.facts[1].values, [{ label: '1 June 2024', datetime: '2024-06-01T10:49:48Z' }]);
	assert.deepEqual(page.fileDetails, [
		{ label: 'File address', values: [literal('https://files.example/a.mp3')] },
		{ label: 'MusicBrainz', values: [{ label: 'Artist', href: 'https://musicbrainz.org/artist/a' }, { label: 'Recording', href: 'https://musicbrainz.org/recording/r' }] },
	]);
	assert.deepEqual(Object.keys(page.other), [`${DCTERMS}creator`, 'urn:unknown']);
	assert.deepEqual(page.other[`${DCTERMS}creator`].values, [entity('urn:someone')]);
});

test('leaves truncated predicates with the others', () => {
	const composers = predicate([entity('urn:composer')], { truncated: true, count: 60 });
	const page = buildTrackPage({ [`${MO}composer`]: composers }, [TRACK]);
	assert.deepEqual(page.facts, []);
	assert.deepEqual(page.other, { [`${MO}composer`]: composers });
});

test('only marks lyrics with a language when there is exactly one real one', () => {
	const lang = (...values) => buildTrackPage({ [`${MEDIA}trackLanguage`]: predicate(values) }, [TRACK]).lyricsLang;
	assert.equal(lang(language('ga')), 'ga');
	assert.equal(lang(language('ga'), language('en')), null);
	assert.equal(lang(language('zxx')), null);
});

test('shows no empty sections for a sparse track', async () => {
	const html = await render({ [`${DCTERMS}identifier`]: predicate([literal('https://files.example/a.mp3')]) });
	assert.match(html, /<p class="byline">Track<\/p>/);
	assert.doesNotMatch(html, /<h2|<h3|<section|Content warning|has-words/);
	assert.match(html, /<main class="track-narrow">/);
	assert.equal(html.match(/<dl/g).length, 1); // in file details
});

test('shows byline links without chips, separated by commas', async () => {
	const track = buildTrackPage({
		'http://xmlns.com/foaf/0.1/maker': predicate([entity('urn:a', 'A'), entity('urn:b', 'B')]),
		[`${MO}composer`]: predicate([entity('urn:c', 'C')]),
	}, [TRACK]);
	const categories = new Map(['urn:a', 'urn:b', 'urn:c'].map(uri => [uri, 'Musical']));
	const html = await ejs.renderFile(fileURLToPath(new URL('../views/track.ejs', import.meta.url)),
		{ uri: 'urn:t', prefLabel: 'A Song', category: null, categories, closureLinks: [], wikipediaLink: null, image: null, aithneOrigin: '', track });
	assert.match(html, /<p class="byline">Track by <a href="[^"]*urn%3Aa">A<\/a>, <a href="[^"]*urn%3Ab">B<\/a><\/p>/);
	assert.match(html, /class="chip" data-category="Musical">C</);
});

test('renders lyrics and comments without added whitespace', async () => {
	const html = await render({
		[`${MO}lyrics`]: predicate([literal('One\nTwo')]),
		'https://schema.org/comment': predicate([literal('Nice')]),
		[`${MEDIA}trackLanguage`]: predicate([language('ga')]),
		[`${MEDIA}trigger`]: predicate([entity('urn:war', 'War')]),
	});
	assert.match(html, /<div class="prewrap" lang="ga">One\nTwo<\/div>/);
	assert.match(html, /<dt>Comment<\/dt>\s*<dd><p class="prewrap">Nice<\/p><\/dd>\s*<\/dl>/);
	assert.match(html, /<p>Content warning: <a href="\/explore\/item\?uri=urn%3Awar">War<\/a><\/p>\s*<section class="lyrics">\s*<h2>Lyrics<\/h2>/);
	assert.match(html, /<main class="track-wide">/);
});

// Raw SPARQL bindings for predicates which have no label
const unlabelledBindings = values => Object.entries(values).map(([predicate, value]) => ({
	predicate: { type: 'uri', value: predicate },
	object: { type: 'literal', value },
}));
const UNLABELLED = {
	[`${MO}duration`]: 'PT230S',
	'https://schema.org/comment': 'Nice',
	'https://schema.org/ratingValue': '7',
	'urn:unnamed': 'hidden',
};

test('finds duration, rating and comment although the data has no labels for them', () => {
	const { predicates, unlabelled, typeEntries } = processBindings(unlabelledBindings(UNLABELLED));
	const page = buildTrackPage(predicates, typeEntries, unlabelled);
	assert.deepEqual(page.facts, [
		{ label: 'Duration', values: [literal('3:50')] },
		{ label: 'Rating', values: [literal('7 out of 10')] },
	]);
	assert.deepEqual(page.comments, [literal('Nice')]);
	assert.deepEqual(page.other, {});
});

test('keeps unlabelled predicates off a generic item page', async () => {
	const { predicates, types } = processBindings(unlabelledBindings(UNLABELLED));
	const html = await ejs.renderFile(
		fileURLToPath(new URL('../views/item.ejs', import.meta.url)),
		{ uri: 'urn:1', prefLabel: 'A Thing', types, predicates, category: null, closureLinks: [], wikipediaLink: null, image: null, aithneOrigin: '' },
	);
	assert.doesNotMatch(html, /PT230S|Nice|hidden/);
});

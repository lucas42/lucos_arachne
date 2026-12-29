import { test } from 'node:test';
import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import ejs from 'ejs';
import { buildEventPage } from './eventPage.js';
import { chooseTemplate } from './templates.js';

const EOLAS = 'https://eolas.l42.eu/ontology/';
const MEDIA = 'https://media-api.l42.eu/ontology#';
const RDFS_LABEL = 'http://www.w3.org/2000/01/rdf-schema#label';
const TYPE = { uri: `${EOLAS}HistoricalEvent`, label: 'Historical Event' };

const predicate = (label, ...labels) => ({ label, values: labels.map(value => ({ label: value })), truncated: false });
const build = ({ predicates = {}, unlabelled = {}, types = [TYPE], years = {} } = {}) =>
	buildEventPage(predicates, types, unlabelled, years, 'The War');

test('historical events have their own template', () => {
	assert.equal(chooseTemplate([TYPE]), 'event');
});

test('dates the byline as the timeline does', () => {
	const byline = (start, end) => build({ years: { start, end } }).byline;
	assert.equal(byline('1939', '1945'), 'Historical event · 1939–1945');
	assert.equal(byline('1995', '1995'), 'Historical event · 1995');
	assert.equal(byline('-167', '-141'), 'Historical event · 167–141 BCE');
	assert.equal(byline('-27', '476'), 'Historical event · 27 BCE – 476 CE');
	assert.equal(byline('1939'), 'Historical event · 1939');
	assert.equal(byline(undefined, '1945'), 'Historical event · ended 1945');
	assert.equal(byline(), 'Historical event');
	assert.equal(build({ types: [TYPE, { uri: 'urn:t', label: 'Siege' }], years: { start: '1995' } }).byline, 'Historical event · Siege · 1995');
});

test('replaces the year predicates, but keeps a year which isn\'t a number', () => {
	const predicates = { [`${EOLAS}startYear`]: predicate('Started In', 'a'), [`${EOLAS}endYear`]: predicate('Ended In', 'b') };
	assert.deepEqual(build({ predicates, years: { start: '1939', end: '1945' } }).other, {});
	const page = build({ predicates, years: { start: 'long ago', end: '1945' } });
	assert.equal(page.byline, 'Historical event · ended 1945');
	assert.deepEqual(Object.keys(page.other), [`${EOLAS}startYear`]);
});

test('lists alternate names other than the title, labelled or not', () => {
	const names = predicate('label', 'The War', 'The Big War');
	assert.deepEqual(build({ predicates: { [RDFS_LABEL]: names } }).altNames, ['The Big War']);
	assert.deepEqual(build({ unlabelled: { [RDFS_LABEL]: { ...names, label: null } } }).altNames, ['The Big War']);
});

test('orders the sections and leaves unknown and truncated predicates in other', () => {
	const page = build({
		predicates: {
			[`${MEDIA}associatedTrack`]: predicate('associated', 'C'),
			[`${EOLAS}commemoratedBy`]: predicate('commemorated by', 'A'),
			[`${MEDIA}subjectOf`]: predicate('subject of', 'B'),
			[`${MEDIA}mentionedBy`]: { ...predicate('mentioned by', 'D'), truncated: true, count: 60 },
			'urn:unknown': predicate('unknown', 'E'),
		},
		unlabelled: { 'urn:nameless': predicate(null, 'F') },
	});
	assert.deepEqual(page.sections.map(section => section.heading), ['Commemorated by', 'Tracks about this event', 'Associated tracks']);
	assert.deepEqual(Object.keys(page.other), [`${MEDIA}mentionedBy`, 'urn:unknown']);
});

test('renders one date line, leaving out what has no value', async () => {
	const event = build({ predicates: { [`${MEDIA}subjectOf`]: predicate('subject of', 'A Made-Up Song') }, years: { start: '1939', end: '1945' } });
	const html = await ejs.renderFile(fileURLToPath(new URL('../views/event.ejs', import.meta.url)),
		{ event, prefLabel: 'The War', category: 'Historical', categories: new Map(), closureLinks: [], wikipediaLink: null, image: null, uri: 'urn:e', aithneOrigin: '' });
	assert.match(html, /<p class="byline">Historical event · 1939–1945<\/p>/);
	assert.match(html, /<h2>Tracks about this event<\/h2>/);
	assert.doesNotMatch(html, /Also known as|Commemorated|>Type</);
});

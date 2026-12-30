import { test } from 'node:test';
import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import ejs from 'ejs';
import { buildPlacePage } from './placePage.js';
import { heading, renameHeadings } from './headings.js';
import { chooseTemplate } from './templates.js';

const EOLAS = 'https://eolas.l42.eu/ontology/';
const MEDIA = 'https://media-api.l42.eu/ontology#';
const PLACE = 'https://eolas.l42.eu/metadata/place/';
const COUNTRY = { uri: 'https://eolas.l42.eu/metadata/placetype/9/', label: 'Country' };

const value = (id, label) => ({ uri: `${PLACE}${id}/`, label });
const predicate = (values, extra = {}) => ({ label: 'Label', values, truncated: false, ...extra });
const universe = value(373, 'The Universe');
const earth = value(6, 'Earth');
const europe = value(15, 'Europe');
const categories = new Map([[universe.uri, 'Cosmic'], [earth.uri, 'Cosmic'], [europe.uri, 'Terrestrial']]);
const build = (predicates, unlabelled = {}) => buildPlacePage(predicates, [COUNTRY], unlabelled, categories, 'France');
const names = chains => chains.flatMap(row => row.places.flat()).map(place => place.label);

test('any place type gets the place template', () => {
	assert.equal(chooseTemplate([COUNTRY]), 'place');
});

test('leaves cosmic places above Earth out of the chain for places on Earth', () => {
	const containedIn = predicate([universe, earth, europe], { chainPairs: [{ child: europe.uri, parent: earth.uri }] });
	assert.deepEqual(names(build({ [`${EOLAS}containedIn`]: containedIn }).chains), ['Earth', 'Europe']);
});

test('keeps the whole chain for places which aren\'t on Earth', () => {
	const page = build({ [`${EOLAS}containedIn`]: predicate([universe]) });
	assert.deepEqual(names(page.chains), ['The Universe']);
});

test('has just Earth in the chain for a continent or ocean', () => {
	assert.deepEqual(names(build({ [`${EOLAS}containedIn`]: predicate([universe, earth]) }).chains), ['Earth']);
});

test('moves fictional, partly in and other names to the top', () => {
	const page = build(
		{ [`${EOLAS}partiallyContainedIn`]: predicate([europe]) },
		{
			[`${EOLAS}isFictional`]: predicate([{ label: 'true' }], { label: null }),
			'http://www.w3.org/2000/01/rdf-schema#label': predicate([{ label: 'France' }, { label: 'An Fhrainc' }], { label: null }),
		},
	);
	assert.equal(page.byline, 'Fictional · Country');
	assert.deepEqual(page.partlyIn, [europe]);
	assert.deepEqual(page.altNames, ['An Fhrainc']);
	assert.deepEqual(page.sections, []);
});

test('orders sections, keeping truncated and unknown ones', () => {
	const page = build({
		'urn:unknown': predicate([]),
		[`${MEDIA}mentionedBy`]: predicate([]),
		[`${MEDIA}subjectOf`]: predicate([]),
		[`${EOLAS}contains`]: predicate([], { truncated: true, count: 60 }),
	});
	assert.deepEqual(page.sections.map(([uri]) => uri), [`${EOLAS}contains`, `${MEDIA}subjectOf`, `${MEDIA}mentionedBy`, 'urn:unknown']);
});

test('names the track headings after the kind of page', () => {
	assert.equal(heading(`${MEDIA}subjectOf`, 'place'), 'Tracks about this place');
	assert.equal(heading(`${MEDIA}mentionedBy`, 'event'), 'Tracks mentioning this event');
	assert.equal(heading(`${MEDIA}subjectOf`, 'item'), 'Tracks about this');
	assert.equal(heading('urn:unknown', 'place'), undefined);
});

test('renders the place page', async () => {
	const predicates = { [`${EOLAS}containedIn`]: predicate([europe]), [`${EOLAS}contains`]: predicate([value(1, 'Paris')]) };
	renameHeadings(predicates, 'place');
	const html = await ejs.renderFile(fileURLToPath(new URL('../views/place.ejs', import.meta.url)),
		{ place: build(predicates), prefLabel: 'France', category: null, categories, closureLinks: [], wikipediaLink: null, image: null, uri: 'urn:p', aithneOrigin: '' });
	assert.match(html, /<h1>France<\/h1>/);
	assert.match(html, /<p class="byline">Country<\/p>/);
	assert.match(html, /aria-label="Contained in"/);
	assert.match(html, /<h2 class="predicate-label renamed">\s*Places inside\s*<\/h2>/);
	assert.doesNotMatch(html, /Partly in|Also known as|>Type</);
});

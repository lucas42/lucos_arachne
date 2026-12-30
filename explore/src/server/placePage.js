// Arranges a place's predicates into what the place template shows.

import { containmentChains } from './containmentChains.js';
import { groupByType } from './placeGroups.js';

const EOLAS = 'https://eolas.l42.eu/ontology/';
const RDFS_LABEL = 'http://www.w3.org/2000/01/rdf-schema#label';
const EARTH = 'https://eolas.l42.eu/metadata/place/6/';
const MEDIA = 'https://media-api.l42.eu/ontology#';

// Shown grouped by type, so always needed in full
export const GROUPED_PREDICATES = [`${EOLAS}contains`, `${EOLAS}partiallyContains`];

// Predicates not listed here follow these, in the order they arrived
const SECTION_ORDER = [
	`${EOLAS}contains`,
	`${EOLAS}partiallyContains`,
	`${EOLAS}territoryOf`,
	`${EOLAS}hasTerritory`,
	`${EOLAS}bounds`,
	`${EOLAS}boundedBy`,
	`${EOLAS}metonym`,
	`${EOLAS}indigenousGroup`,
	`${EOLAS}indigenousLanguage`,
	'http://www.wikidata.org/prop/direct/P2936',
	`${MEDIA}subjectOf`,
	`${MEDIA}mentionedBy`,
];

/**
 * @param predicates   as returned by processBindings, with truncated ones marked and
 *                     containedIn's `chainPairs` set
 * @param typeEntries  as returned by processBindings
 * @param unlabelled   as returned by processBindings; only the fields named here are shown
 * @param categories   Map of URI to category name
 * @param prefLabel    the page's title
 * @param types        as returned by placeTypes, for the grouped predicates
 * @param names        as returned by plainNames, for the grouped predicates
 */
export function buildPlacePage(predicates, typeEntries, unlabelled, categories, prefLabel, types = new Map(), names = new Map()) {
	const other = { ...unlabelled, ...predicates };

	// Removes and returns a predicate. A truncated one stays in `other`.
	function take(predicate) {
		const found = other[predicate];
		if (!found || found.truncated) return { values: [] };
		delete other[predicate];
		return found;
	}

	const fictional = take(`${EOLAS}isFictional`).values.some(value => value.label === 'true');
	const byline = [fictional && 'Fictional', ...typeEntries.map(type => type.label)].filter(Boolean).join(' · ');

	const containedIn = take(`${EOLAS}containedIn`);
	// Everywhere on Earth is inside the same cosmic places, so only Earth itself is kept
	const onEarth = containedIn.values.some(value => value.uri === EARTH);
	const containers = containedIn.values.filter(value => !(onEarth && value.uri !== EARTH && categories.get(value.uri) === 'Cosmic'));
	const chains = containmentChains(containers.filter(value => value.uri), containedIn.chainPairs ?? []);

	const partlyIn = take(`${EOLAS}partiallyContainedIn`).values;
	const altNames = [...new Set(take(RDFS_LABEL).values.map(value => value.label))].filter(name => name !== prefLabel);

	for (const [predicate, { label }] of Object.entries(other)) {
		if (!label) delete other[predicate]; // nothing to head it with
	}
	for (const predicate of GROUPED_PREDICATES) {
		if (other[predicate]) other[predicate] = { ...other[predicate], groups: groupByType(other[predicate].values, types, names) };
	}
	const rank = ([predicate]) => (SECTION_ORDER.indexOf(predicate) + 1) || SECTION_ORDER.length + 1;
	const sections = Object.entries(other).sort((a, b) => rank(a) - rank(b));

	return { byline, chains, partlyIn, altNames, sections };
}

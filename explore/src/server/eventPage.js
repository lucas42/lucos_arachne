// Arranges a historical event's predicates into what the event template shows.

import { formatYearRange } from './formatYearRange.js';

const EOLAS = 'https://eolas.l42.eu/ontology/';
const MEDIA = 'https://media-api.l42.eu/ontology#';
const RDFS_LABEL = 'http://www.w3.org/2000/01/rdf-schema#label';
const FOAF_DEPICTION = 'http://xmlns.com/foaf/0.1/depiction';

const SECTIONS = [
	['Commemorated by', `${EOLAS}commemoratedBy`],
	['Tracks about this event', `${MEDIA}subjectOf`],
	['Tracks mentioning this event', `${MEDIA}mentionedBy`],
	['Associated tracks', `${MEDIA}associatedTrack`],
];

const toYear = value => /^-?\d+$/.test(value ?? '') ? Number(value) : null;

function dateLabel(start, end) {
	if (start !== null) return formatYearRange(start, end ?? start);
	if (end !== null) return `ended ${formatYearRange(end, end)}`;
	return null;
}

/**
 * @param predicates   as returned by processBindings, with truncated ones marked
 * @param typeEntries  as returned by processBindings
 * @param unlabelled   as returned by processBindings; only the fields named here are shown
 * @param years        { start, end } as written in the data, if at all
 * @param prefLabel    the page's title
 */
export function buildEventPage(predicates, typeEntries, unlabelled, years, prefLabel) {
	const other = { ...unlabelled, ...predicates };
	delete other[FOAF_DEPICTION]; // shown as the image

	// Removes and returns a predicate's values. A truncated one stays in `other`.
	function take(predicate) {
		const found = other[predicate];
		if (!found || found.truncated) return [];
		delete other[predicate];
		return found.values;
	}

	const start = toYear(years.start);
	const end = toYear(years.end);
	if (start !== null) delete other[`${EOLAS}startYear`];
	if (end !== null) delete other[`${EOLAS}endYear`];

	const byline = [
		'Historical event',
		...typeEntries.filter(type => type.uri !== `${EOLAS}HistoricalEvent` && type.label).map(type => type.label),
		dateLabel(start, end),
	].filter(Boolean).join(' · ');
	const altNames = [...new Set(take(RDFS_LABEL).map(value => value.label))].filter(name => name !== prefLabel);
	const sections = SECTIONS
		.map(([heading, predicate]) => ({ heading, values: take(predicate) }))
		.filter(section => section.values.length > 0);

	for (const [predicate, { label }] of Object.entries(other)) {
		if (!label) delete other[predicate]; // nothing to head it with
	}

	return { byline, altNames, sections, other };
}

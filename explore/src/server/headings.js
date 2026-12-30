// Arachne's own headings for some relationships, in place of the labels in the data

const EOLAS = 'https://eolas.l42.eu/ontology/';
const MEDIA = 'https://media-api.l42.eu/ontology#';

export const TRACK_PREDICATES = [`${MEDIA}subjectOf`, `${MEDIA}mentionedBy`];

/**
 * @param predicate  URI
 * @param kind       which template the subject's page uses
 * @returns the heading to use, or undefined to keep the data's own label
 */
export function heading(predicate, kind) {
	const thing = kind === 'place' || kind === 'event' ? ` this ${kind}` : ' this';
	return {
		[`${MEDIA}subjectOf`]: `Tracks about${thing}`,
		[`${MEDIA}mentionedBy`]: `Tracks mentioning${thing}`,
		[`${EOLAS}contains`]: 'Places inside',
		[`${EOLAS}partiallyContains`]: 'Places partly inside',
	}[predicate];
}

export function renameHeadings(predicates, kind) {
	for (const [uri, predicate] of Object.entries(predicates)) {
		const label = heading(uri, kind);
		// `renamed` headings are already written as they should be shown
		if (label) Object.assign(predicate, { label, renamed: true });
	}
}

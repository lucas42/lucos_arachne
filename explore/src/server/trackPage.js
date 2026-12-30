// Arranges a track's predicates into the groups the track template shows.

import { translateLinks } from './translateLinks.js';

const MO = 'http://purl.org/ontology/mo/';
const MEDIA = 'https://media-api.l42.eu/ontology#';
const DCTERMS = 'http://purl.org/dc/terms/';
const FOAF = 'http://xmlns.com/foaf/0.1/';
const SCHEMA = 'https://schema.org/';

const TRACK = `${MO}Track`;

const LANGUAGE_URI = /^https:\/\/eolas\.l42\.eu\/metadata\/language\/([a-z-]+)\/$/i;
const NOT_A_LANGUAGE = ['zxx', 'und', 'mul', 'mis'];
const MUSICBRAINZ_URI = /^https?:\/\/musicbrainz\.org\//;
const MONTHS = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'];

// An xsd:duration as m:ss or h:mm:ss
export function formatDuration(value) {
	const match = value.match(/^PT(?=\d)(?:(\d+)H)?(?:(\d+)M)?(?:(\d+(?:\.\d+)?)S)?$/);
	if (!match) return value;
	const [hours, minutes, seconds] = match.slice(1).map(part => Number(part ?? 0));
	const total = Math.floor(hours * 3600 + minutes * 60 + seconds);
	const pad = number => String(number).padStart(2, '0');
	const h = Math.floor(total / 3600);
	const m = Math.floor(total / 60) % 60;
	return h ? `${h}:${pad(m)}:${pad(total % 60)}` : `${m}:${pad(total % 60)}`;
}

// The date as written, so that no time zone can move it. Null if it isn't a date.
export function formatDate(value) {
	const match = value.match(/^(\d{4})-(\d\d)-(\d\d)(?:T\d\d:\d\d(?::\d\d(?:\.\d+)?)?(?:Z|[+-]\d\d:\d\d)?)?$/);
	if (!match) return null;
	const [year, month, day] = match.slice(1).map(Number);
	const date = new Date(Date.UTC(year, month - 1, day));
	if (date.getUTCMonth() !== month - 1 || date.getUTCDate() !== day) return null;
	return `${day} ${MONTHS[month - 1]} ${year}`;
}

export function formatRating(value) {
	return /^\d+(\.\d+)?$/.test(value) ? `${value} out of 10` : value;
}

const isLiteral = value => !value.uri && !value.inlinePredicates;
const formatLiteral = format => value => isLiteral(value) ? { ...value, label: format(value.label) } : value;
const dated = value => {
	const label = isLiteral(value) && formatDate(value.label);
	return label ? { ...value, label, datetime: value.label } : value;
};
const musicbrainz = label => ({
	match: value => MUSICBRAINZ_URI.test(value.uri ?? ''),
	format: value => ({ label, href: value.uri }),
});

/**
 * @param predicates   as returned by processBindings, with truncated ones marked
 * @param typeEntries  as returned by processBindings
 * @param unlabelled   as returned by processBindings; only the fields named here are shown
 */
export function buildTrackPage(predicates, typeEntries, unlabelled = {}) {
	const other = { ...unlabelled, ...predicates };

	// Removes and returns a predicate's values. Any which don't match, and any
	// truncated predicate, stay in `other`.
	function take(predicate, { match = () => true, format = value => value } = {}) {
		const found = other[predicate];
		if (!found || found.truncated) return [];
		const rest = found.values.filter(value => !match(value));
		if (rest.length > 0) other[predicate] = { ...found, values: rest };
		else delete other[predicate];
		return found.values.filter(match).map(format);
	}
	const rows = fields => fields.map(([label, values]) => ({ label, values })).filter(row => row.values.length > 0);

	const artists = take(`${FOAF}maker`);
	const albums = take(`${MEDIA}onAlbum`);
	const years = take(`${DCTERMS}date`);
	const composers = take(`${MO}composer`);
	const producers = take(`${MO}producer`);
	const languages = take(`${MEDIA}trackLanguage`);
	const facts = rows([
		['Composer', composers],
		['Producer', producers],
		['Language', languages],
		['Duration', take(`${MO}duration`, { format: formatLiteral(formatDuration) })],
		['Dance', take(`${MEDIA}dance`)],
		['Singalong', take(`${MEDIA}singalong`)],
		['Rating', take(`${SCHEMA}ratingValue`, { format: formatLiteral(formatRating) })],
		['About', take(`${MEDIA}about`)],
		['Mentions', take(`${MEDIA}mentions`)],
		['Associated with', take(`${MEDIA}associatedWith`)],
		['Theme tune for', take(`${MEDIA}theme_tune`)],
		['Soundtrack of', take(`${MEDIA}soundtrack`)],
		['Memory', take(`${MEDIA}memory`)],
		['Added', take(`${MEDIA}dateAdded`, { format: dated })],
		['Type', typeEntries.filter(type => type.uri !== TRACK && type.label).map(type => ({ label: type.label }))],
	]);
	const comments = take(`${SCHEMA}comment`, { match: isLiteral });
	const warnings = take(`${MEDIA}trigger`);
	const lyrics = take(`${MO}lyrics`, { match: isLiteral });
	const code = languages.length === 1 && languages[0].uri?.match(LANGUAGE_URI)?.[1];
	const fileDetails = rows([
		['Source', take(`${DCTERMS}source`)],
		['Availability', take(`${MEDIA}availability`)],
		['File address', take(`${DCTERMS}identifier`, { match: isLiteral })],
		['MusicBrainz', [
			...take(`${DCTERMS}creator`, musicbrainz('Artist')),
			...take(`${DCTERMS}identifier`, musicbrainz('Recording')),
			...take(`${DCTERMS}isPartOf`, musicbrainz('Release')),
		]],
	]);

	for (const [predicate, { label }] of Object.entries(other)) {
		if (!label) delete other[predicate]; // nothing to head it with
	}

	const onlyEnglish = languages.length > 0 && languages.every(language => language.uri?.match(LANGUAGE_URI)?.[1] === 'en');

	return {
		translateLinks: onlyEnglish || lyrics.length === 0 ? [] : translateLinks(lyrics.map(value => value.label).join('\n\n')),
		artists, albums, years, facts, comments, warnings, lyrics,
		lyricsLang: code && !NOT_A_LANGUAGE.includes(code.toLowerCase()) ? code : null,
		fileDetails, other,
		hasWords: lyrics.length > 0 || warnings.length > 0,
	};
}

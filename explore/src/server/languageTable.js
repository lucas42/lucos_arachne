// Combines a place's languages and ethnic groups into one table

const EOLAS = 'https://eolas.l42.eu/ontology/';
export const INDIGENOUS_GROUP = `${EOLAS}indigenousGroup`;
export const INDIGENOUS_LANGUAGE = `${EOLAS}indigenousLanguage`;
export const WIDELY_SPOKEN = 'http://www.wikidata.org/prop/direct/P2936';
export const LANGUAGE_PREDICATES = [INDIGENOUS_GROUP, INDIGENOUS_LANGUAGE, WIDELY_SPOKEN];

const byLabel = (a, b) => a.label.localeCompare(b.label);

/** A Map of ethnic group URI to its native languages, as [{ uri, label }] */
export async function nativeLanguages(groups, sparql) {
	const languages = new Map();
	const uris = groups.filter(group => group.uri).map(group => `<${group.uri}>`);
	if (uris.length === 0) return languages;
	const bindings = await sparql(`
		PREFIX skos: <http://www.w3.org/2004/02/skos/core#>
		SELECT DISTINCT ?group ?language ?label WHERE {
			VALUES ?group { ${uris.join(' ')} }
			?group <http://www.wikidata.org/prop/direct/P103> ?language .
			?language skos:prefLabel ?label .
		}
	`);
	for (const { group, language, label } of bindings) {
		const found = languages.get(group.value) ?? [];
		if (!found.some(other => other.uri === language.value)) found.push({ uri: language.value, label: label.value });
		languages.set(group.value, found.sort(byLabel));
	}
	return languages;
}

/**
 * One row per language listed for the place, then one per group none of whose
 * native languages is listed.
 *
 * @param indigenous  the place's indigenous languages
 * @param spoken      languages widely spoken there
 * @param groups      its indigenous ethnic groups
 * @param native      as returned by nativeLanguages
 * @returns {{ columns: {key, heading, empty}[], rows: Object[] }} a column which
 *          would have nothing in it is left out
 */
export function languageTable(indigenous, spoken, groups, native) {
	const listed = new Map([...indigenous, ...spoken].map(language => [language.uri ?? language.label, language]));
	const includes = (values, language) => values.some(value => (value.uri ?? value.label) === (language.uri ?? language.label));
	const speaks = (group, language) => includes(native.get(group.uri) ?? [], language);
	const sortedGroups = [...groups].sort(byLabel);

	const rows = [...listed.values()].sort(byLabel).map(language => ({
		language: [language],
		group: sortedGroups.filter(group => speaks(group, language)),
		status: [[includes(indigenous, language) && 'indigenous', includes(spoken, language) && 'widely spoken'].filter(Boolean).join(', ')]
			.map(text => ({ label: text[0].toUpperCase() + text.slice(1) })),
	}));
	for (const group of sortedGroups) {
		if ([...listed.values()].some(language => speaks(group, language))) continue;
		rows.push({ language: native.get(group.uri) ?? [], group: [group], status: [], unlisted: true });
	}

	const columns = [
		{ key: 'language', heading: 'Language', empty: 'Not recorded' },
		{ key: 'group', heading: 'Ethnic group', empty: 'None listed' },
		{ key: 'status', heading: 'In this place', empty: 'Not listed' },
	].filter(column => rows.some(row => row[column.key].length > 0));
	return { columns, rows };
}

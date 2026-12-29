// Which template an item page uses, by the item's type

const TEMPLATES = {
	'http://purl.org/ontology/mo/Track': 'track',
	'https://eolas.l42.eu/ontology/HistoricalEvent': 'event',
};

export function chooseTemplate(typeEntries) {
	return typeEntries.map(type => TEMPLATES[type.uri]).find(Boolean) ?? 'item';
}

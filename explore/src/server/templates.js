// Which template an item page uses, by the item's type

const TEMPLATES = {
	'http://purl.org/ontology/mo/Track': 'track',
	'https://eolas.l42.eu/ontology/HistoricalEvent': 'event',
};

// Every eolas place type shares one template
const PLACE_TYPE_PREFIX = 'https://eolas.l42.eu/metadata/placetype/';

export function chooseTemplate(typeEntries) {
	return typeEntries.map(type => TEMPLATES[type.uri]).find(Boolean)
		?? (typeEntries.some(type => type.uri.startsWith(PLACE_TYPE_PREFIX)) ? 'place' : 'item');
}

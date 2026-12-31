// Links which open lyrics in Google Translate. Its address format isn't documented.

const PREFIX = 'https://translate.google.com/?sl=auto&tl=en&op=translate&text=';
// The box silently drops anything longer, and longer addresses are refused
export const MAX_TEXT = 5000;
export const MAX_ENCODED = 15000;

const fits = text => text.length <= MAX_TEXT && encodeURIComponent(text).length <= MAX_ENCODED;

// A line which is too long by itself, split at spaces where it has them
function splitLine(line) {
	const pieces = [];
	let rest = line;
	while (!fits(rest)) {
		let end = 0, length = 0, encoded = 0;
		for (const character of rest) {
			length += character.length;
			encoded += encodeURIComponent(character).length;
			if (length > MAX_TEXT || encoded > MAX_ENCODED) break;
			end += character.length;
		}
		const space = rest.lastIndexOf(' ', end);
		const cut = space > 0 ? space : end;
		pieces.push(rest.slice(0, cut));
		rest = rest.slice(space > 0 ? cut + 1 : cut);
	}
	return [...pieces, rest];
}

/** The text in as few parts as will each fit in an address, split between lines */
export function splitText(text) {
	const parts = [];
	let part = null;
	for (const line of text.toWellFormed().replace(/\r\n?/g, '\n').split('\n').flatMap(splitLine)) {
		const joined = part === null ? line : `${part}\n${line}`;
		if (fits(joined)) part = joined;
		else {
			parts.push(part);
			part = line;
		}
	}
	parts.push(part);
	return parts.map(each => each.trim()).filter(Boolean);
}

export function translateLinks(text) {
	const parts = splitText(text);
	return parts.map((part, i) => ({
		href: PREFIX + encodeURIComponent(part),
		label: parts.length > 1 ? `Part ${i + 1}` : 'Translate',
		// Says what the short label doesn't
		title: parts.length > 1
			? `Part ${i + 1} of ${parts.length}: translate lyrics with Google (opens in a new tab)`
			: 'Translate lyrics with Google (opens in a new tab)',
	}));
}

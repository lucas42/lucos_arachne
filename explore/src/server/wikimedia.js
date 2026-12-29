// Finds a freely-licensed image on Wikimedia Commons for Wikipedia article titles.
// Only ever calls the fixed API hosts below; titles are passed as encoded parameters.

const WIKIPEDIA_API = 'https://en.wikipedia.org/w/api.php';
const WIKIDATA_API = 'https://www.wikidata.org/w/api.php';
const COMMONS_API = 'https://commons.wikimedia.org/w/api.php';
const USER_AGENT = 'lucos_arachne (https://github.com/lucas42/lucos_arachne)';
const IMAGE_HOSTS = ['upload.wikimedia.org', 'thumb.wikimedia.org'];
const IMAGE_WIDTH = 480;
const BATCH_SIZE = 50;
// Wikidata's general image, locator map and flag, in order of preference
const IMAGE_PROPERTIES = ['P18', 'P242', 'P41'];
// Longer than the page is prepared to wait, so that a slow lookup still fills the cache.
const REQUEST_TIMEOUT_MS = 5000;
const CACHE_MS = 24 * 60 * 60 * 1000;

const ENTITIES = { amp: '&', lt: '<', gt: '>', quot: '"', apos: "'", nbsp: ' ' };

const VOID_ELEMENTS = ['br', 'hr', 'img', 'input', 'link', 'meta', 'wbr'];
const MAX_HTML_LENGTH = 10000;

// The text a browser would show: without tags, styles, scripts or hidden elements.
function visibleText(html) {
	const open = []; // { name, hidden } for each unclosed element
	let text = '';
	// Splitting on a capture group puts the tags at the odd positions
	html.split(/(<[^<>]*>)/).forEach((part, i) => {
		if (i % 2 === 0) {
			if (!open.some(element => element.hidden)) text += part;
			return;
		}
		const name = part.match(/^<\/?([a-z0-9]+)/i)?.[1].toLowerCase();
		if (!name) return;
		if (part.startsWith('</')) {
			const index = open.map(element => element.name).lastIndexOf(name);
			if (index >= 0) open.length = index;
		} else if (name === 'br') {
			text += ' ';
		} else if (!VOID_ELEMENTS.includes(name) && !part.endsWith('/>')) {
			open.push({ name, hidden: name === 'style' || name === 'script' || /display:\s*none/i.test(part) });
		}
	});
	return text;
}

export function toPlainText(html) {
	return visibleText((html || '').slice(0, MAX_HTML_LENGTH))
		.replace(/&(#x[0-9a-f]+|#[0-9]+|[a-z]+);/gi, (match, entity) => {
			if (entity[0] !== '#') return ENTITIES[entity.toLowerCase()] ?? match;
			const code = entity[1].toLowerCase() === 'x' ? parseInt(entity.slice(2), 16) : parseInt(entity.slice(1), 10);
			return code <= 0x10FFFF ? String.fromCodePoint(code) : match;
		})
		.replace(/\s+/g, ' ')
		.trim();
}

function parseUrl(value) {
	try {
		return new URL(value);
	} catch {
		return null;
	}
}

function webUrl(value) {
	const url = parseUrl(value);
	return url && ['https:', 'http:'].includes(url.protocol) ? url.href : null;
}

export function commonsImageUrl(value) {
	const url = parseUrl(value);
	if (!url || url.protocol !== 'https:' || !IMAGE_HOSTS.includes(url.host)) return null;
	if (url.username || url.password || !url.pathname.startsWith('/wikipedia/commons/')) return null;
	return url.href;
}

// Turns a Commons `imageinfo` entry into an image, or null if it can't be shown.
function toImage(info) {
	const url = commonsImageUrl(info?.thumburl);
	const licence = toPlainText(info?.extmetadata?.LicenseShortName?.value);
	if (!url || !licence) return null;
	const sourcePage = webUrl(info.descriptionurl);
	return {
		url,
		width: info.thumbwidth || null,
		height: info.thumbheight || null,
		credit: {
			author: toPlainText(info.extmetadata.Artist?.value) || null,
			licence,
			licenceUrl: webUrl(info.extmetadata.LicenseUrl?.value),
			sourcePage: sourcePage?.startsWith('https://commons.wikimedia.org/') ? sourcePage : null,
		},
	};
}

// The APIs rename titles (normalisation, then redirects); follow that chain.
function resolveTitle(query, title) {
	for (const step of [query.normalized, query.redirects]) {
		title = step?.find(r => r.from === title)?.to ?? title;
	}
	return title;
}

function bestValue(entity, property) {
	const claims = (entity?.claims?.[property] ?? []).filter(c => c.rank !== 'deprecated');
	const claim = claims.find(c => c.rank === 'preferred') ?? claims[0];
	return claim?.mainsnak?.datavalue?.value ?? null;
}

export function createWikimediaLookup({ fetch = globalThis.fetch, now = Date.now } = {}) {
	const cache = new Map(); // Wikipedia title -> { expires, image }

	async function get(api, params) {
		const url = `${api}?${new URLSearchParams({ ...params, format: 'json', formatversion: '2' })}`;
		const response = await fetch(url, {
			headers: { 'User-Agent': USER_AGENT },
			signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
		});
		if (!response.ok) throw new Error(`Received ${response.status} from ${new URL(api).host}`);
		const data = await response.json();
		if (data.error) throw new Error(`Error from ${new URL(api).host}: ${data.error.code}`);
		return data;
	}

	async function fetchImages(titles) {
		const { query } = await get(WIKIPEDIA_API, {
			action: 'query', prop: 'pageprops', ppprop: 'wikibase_item|page_image_free', redirects: '1', titles: titles.join('|'),
		});
		const itemIds = new Map(); // title -> Wikidata ID
		const mainImages = new Map(); // title -> the article's freely-licensed main image
		for (const title of titles) {
			const resolved = resolveTitle(query, title);
			const props = query.pages.find(p => p.title === resolved)?.pageprops;
			if (props?.wikibase_item) itemIds.set(title, props.wikibase_item);
			if (props?.page_image_free) mainImages.set(title, props.page_image_free);
		}

		const { entities } = itemIds.size === 0 ? {} : await get(WIKIDATA_API, {
			action: 'wbgetentities', props: 'claims', ids: [...new Set(itemIds.values())].join('|'),
		});
		const files = new Map(); // title -> Commons file names, best first
		for (const title of titles) {
			const names = IMAGE_PROPERTIES.map(p => bestValue(entities?.[itemIds.get(title)], p));
			// Wikipedia picks this one itself, so it comes last
			names.push(mainImages.get(title));
			files.set(title, names.filter(Boolean).map(f => `File:${f}`));
		}

		const images = new Map(titles.map(t => [t, null]));
		// One file per title each time, which keeps within the API's limit on titles
		for (let choice = 0; choice <= IMAGE_PROPERTIES.length; choice++) {
			const wanted = [...files].filter(([title, names]) => !images.get(title) && names[choice]);
			if (wanted.length === 0) break;
			const { query: fileQuery } = await get(COMMONS_API, {
				action: 'query', prop: 'imageinfo', iiprop: 'url|size|extmetadata', iiurlwidth: String(IMAGE_WIDTH),
				iiextmetadatafilter: 'Artist|LicenseShortName|LicenseUrl', titles: [...new Set(wanted.map(([, names]) => names[choice]))].join('|'),
			});
			for (const [title, names] of wanted) {
				const resolved = resolveTitle(fileQuery, names[choice]);
				images.set(title, toImage(fileQuery.pages.find(p => p.title === resolved)?.imageinfo?.[0]));
			}
		}
		return images;
	}

	// Takes Wikipedia titles in order of preference; returns { title, image } for
	// the first with an image, or null.
	return async function firstImage(titles) {
		const wanted = titles.filter(t => t && !t.includes('|')).slice(0, BATCH_SIZE);
		const uncached = [...new Set(wanted.filter(t => !(cache.get(t)?.expires > now())))];
		if (uncached.length > 0) {
			for (const [title, image] of await fetchImages(uncached)) {
				cache.set(title, { image, expires: now() + CACHE_MS });
			}
		}
		const title = wanted.find(t => cache.get(t).image);
		return title ? { title, image: cache.get(title).image } : null;
	};
}

// Images are held in lucos_images, which needs a login, so this system fetches
// them with its own credential and passes them on to the browser.

export const IMAGES_ORIGIN = 'https://images.l42.eu';
const ID_PATTERN = /^[0-9a-f]{64}$/;
const IMAGE_PREFIX = `${IMAGES_ORIGIN}/images/`;
const CONTENT_TYPES = ['image/jpeg', 'image/png'];

/** The browser's path for a lucos_images URL, or null for any other URL. */
export function imagePath(url) {
	if (!url.startsWith(IMAGE_PREFIX)) return null;
	const id = url.slice(IMAGE_PREFIX.length);
	return ID_PATTERN.test(id) ? `/explore/images/${id}` : null;
}

export function createImageProxy({ fetch = globalThis.fetch, timeoutMs = 5000 } = {}) {
	return async function imageProxy(req, res) {
		res.set({ 'Cache-Control': 'private, no-store', 'X-Content-Type-Options': 'nosniff' });
		const { id } = req.params;
		if (!ID_PATTERN.test(id)) return res.sendStatus(404);
		const credential = `${process.env.SYSTEM}-${process.env.ENVIRONMENT}:${process.env.KEY_LUCOS_IMAGES}`;
		try {
			const response = await fetch(`${IMAGE_PREFIX}${id}`, {
				headers: { 'Authorization': `Basic ${Buffer.from(credential).toString('base64')}`, 'User-Agent': process.env.SYSTEM },
				redirect: 'manual',
				signal: AbortSignal.timeout(timeoutMs),
			});
			const type = response.headers.get('content-type');
			if (response.status !== 200 || !CONTENT_TYPES.includes(type)) {
				await response.body?.cancel();
				console.error(`Couldn't fetch image ${id}: status ${response.status}`);
				return res.sendStatus(response.status === 404 ? 404 : 502);
			}
			const body = Buffer.from(await response.arrayBuffer());
			// Images are named after their content, so never change
			res.set({ 'Cache-Control': 'private, max-age=31536000, immutable', 'Content-Type': type });
			res.send(body);
		} catch (error) {
			console.error(`Couldn't fetch image ${id}: ${error.message} ${error.cause?.code ?? ''}`);
			res.sendStatus(502);
		}
	};
}

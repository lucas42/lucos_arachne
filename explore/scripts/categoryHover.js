// The shade of a category's background to use when hovering over its link chips.
// Very dark backgrounds are lightened, as darkening them would barely show.

// Relative luminance, as defined by WCAG, of a #rrggbb colour
function luminance(hex) {
	const [r, g, b] = [1, 3, 5].map(start => {
		const channel = parseInt(hex.slice(start, start + 2), 16) / 255;
		return channel <= 0.04045 ? channel / 12.92 : ((channel + 0.055) / 1.055) ** 2.4;
	});
	return 0.2126 * r + 0.7152 * g + 0.0722 * b;
}

export function categoryHover(background) {
	const lightness = luminance(background);
	const [shade, amount] = lightness < 0.1 ? ['white', 20] : ['black', lightness < 0.4 ? 25 : 15];
	return `color-mix(in srgb, ${background}, ${shade} ${amount}%)`;
}

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { categoryHover } from './categoryHover.js';

test('lightens very dark backgrounds', () => {
	assert.equal(categoryHover('#000060'), 'color-mix(in srgb, #000060, white 20%)');
});

test('darkens mid backgrounds by a quarter', () => {
	assert.equal(categoryHover('#0070d6'), 'color-mix(in srgb, #0070d6, black 25%)');
});

test('darkens light backgrounds a little less', () => {
	assert.equal(categoryHover('#fffc33'), 'color-mix(in srgb, #fffc33, black 15%)');
});

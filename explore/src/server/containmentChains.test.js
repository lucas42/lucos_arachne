import { test } from 'node:test';
import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import ejs from 'ejs';
import { containmentChains } from './containmentChains.js';

// Links are written child<parent. Only direct ones are given: the function closes them up.
function layout(names, links = '') {
	const values = names.split(' ').map(name => ({ uri: name, label: name }));
	const pairs = links.split(' ').filter(Boolean).map(link => {
		const [child, parent] = link.split('<');
		return { child, parent };
	});
	const chain = steps => steps.map(step => step.map(v => v.label).join('&')).join(' ');
	return containmentChains(values, pairs).map(row => row.places ? chain(row.places) : row.branches.map(chain));
}

test('one chain is one row, even with transitive pairs and self pairs', () => {
	assert.deepEqual(layout('C A B', 'C<B B<A C<A A<A'), ['A B C']);
});

test('a single value', () => {
	assert.deepEqual(layout('A'), ['A']);
});

test('a split which does not rejoin', () => {
	assert.deepEqual(layout('E T O M G', 'O<E M<O G<M T<E'), ['E', ['O M G', 'T']]);
});

test('a split which rejoins', () => {
	assert.deepEqual(layout('A B C D', 'B<A C<A D<B D<C'), ['A', ['B', 'C'], 'D']);
});

test('two splits in a row', () => {
	assert.deepEqual(layout('A B C D E F G', 'B<A C<A D<B D<C E<D F<E G<D'), ['A', ['B', 'C'], 'D', ['E F', 'G']]);
});

test('a split within a split repeats the shared place', () => {
	assert.deepEqual(layout('A B C D E F', 'B<A C<B D<B E<C E<D F<A'), ['A', ['B C E', 'B D E', 'F']]);
});

test('no shared places', () => {
	assert.deepEqual(layout('Z B A', 'B<Z'), [['A', 'Z B']]);
});

test('places which contain each other are one step', () => {
	assert.deepEqual(layout('A C B D', 'B<A C<B B<C D<C'), ['A B&C D']);
});

test('renders split rows with a hidden summary and no "also"', async () => {
	const chains = containmentChains([{ uri: 'urn:a', label: 'A' }, { uri: 'urn:b', label: 'B' }], []);
	const html = await ejs.renderFile(fileURLToPath(new URL('../views/partials/predicate.ejs', import.meta.url)),
		{ key: 'k', predicate: { label: 'Contained In Place', chains }, categories: new Map() });
	assert.match(html, /<span class="visually-hidden">Splits into 2 chains:<\/span>/);
	assert.doesNotMatch(html, /also/);
});

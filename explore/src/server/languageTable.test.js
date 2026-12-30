import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';
import { languageTable } from './languageTable.js';

const value = label => ({ uri: `urn:${label}`, label });
const [welsh, oldWelsh, english, chechen, welshPeople, chechens] = ['Welsh', 'Old Welsh', 'English', 'Chechen', 'Welsh people', 'Chechens'].map(value);
const native = new Map([[welshPeople.uri, [oldWelsh, welsh]], [chechens.uri, [chechen]]]);
const text = rows => rows.map(row => ['language', 'group', 'status'].map(key => row[key].map(v => v.label).join(' + ')));
const headings = table => table.columns.map(column => column.heading);

test('gives a language and its group one row, with how it\'s listed', () => {
	const table = languageTable([chechen], [english, chechen], [chechens], native);
	assert.deepEqual(text(table.rows), [['Chechen', 'Chechens', 'Indigenous, widely spoken'], ['English', '', 'Widely spoken']]);
});

test('adds a row for a group whose languages aren\'t listed', () => {
	const table = languageTable([], [english], [welshPeople], native);
	assert.deepEqual(text(table.rows), [['English', '', 'Widely spoken'], ['Old Welsh + Welsh', 'Welsh people', '']]);
	assert.deepEqual(headings(table), ['Language', 'Ethnic group', 'In this place']);
});

test('leaves out columns with nothing in them', () => {
	assert.deepEqual(headings(languageTable([], [english], [], native)), ['Language', 'In this place']);
	assert.deepEqual(headings(languageTable([], [], [welshPeople], native)), ['Language', 'Ethnic group']);
	assert.deepEqual(headings(languageTable([], [], [welshPeople], new Map())), ['Ethnic group']);
	assert.deepEqual(languageTable([], [], [], native).rows, []);
});

test('heads each row with its language, or its group if none is listed', async () => {
	const table = languageTable([], [english], [welshPeople], native);
	const html = await ejs.renderFile(fileURLToPath(new URL('../views/partials/language-table.ejs', import.meta.url)), { table });
	const rowHeaders = [...html.matchAll(/<th class="\w+" scope="row">\s*<a [^>]*>([^<]*)</g)].map(match => match[1]);
	assert.deepEqual(rowHeaders, ['English', 'Welsh people']);
	assert.match(html, /<td class="group">None listed<\/td>/);
	assert.match(html, /<td class="status">Not listed<\/td>/);
});

const ejs = createRequire(import.meta.url)('ejs');

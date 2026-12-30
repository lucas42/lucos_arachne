import { test } from 'node:test';
import assert from 'node:assert/strict';
import { groupByType, placeTypes, plainNames } from './placeGroups.js';

const type = (id, label) => ({ uri: `https://eolas.l42.eu/metadata/placetype/${id}/`, label });
const place = label => ({ uri: `urn:${label}`, label });

test('orders groups by size, then unlisted types, then Other, with places alphabetical', () => {
	const places = ['Nowhere', 'York', 'Zed', 'France', 'Évry', 'Aardvark Hole'].map(place);
	const [nowhere, york, zed, france, evry, hole] = places;
	const city = type(13, 'City');
	const groups = groupByType(places, new Map([
		[york.uri, city], [evry.uri, city], [zed.uri, type(999, 'Zone')], [france.uri, type(9, 'Country')], [hole.uri, type(998, 'Burrow')],
	]));
	assert.deepEqual(groups.map(group => group.label), ['Country', 'City', 'Burrow', 'Zone', 'Other']);
	assert.deepEqual(groups[1].values, [evry, york]);
	assert.deepEqual(groups[4].values, [nowhere]);
});

test('takes the largest type where a place has two', async () => {
	const rows = [type(13, 'City'), type(9, 'Country')].map(({ uri, label }) => ({ uri: { value: 'urn:a' }, type: { value: uri }, label: { value: label } }));
	const types = await placeTypes([place('a')], async () => rows);
	assert.equal(types.get('urn:a').label, 'Country');
});

test('doesn\'t query for no places', async () => {
	await placeTypes([], () => assert.fail('queried'));
});

test('shows the plain name in place of "Name (Type)", but not another of its names', async () => {
	const city = type(13, 'City');
	const york = { uri: 'urn:ny', label: 'New York (City)' };
	const other = { uri: 'urn:other', label: 'Somewhere (Old)' };
	const types = new Map([[york.uri, city], [other.uri, city]]);
	const names = await plainNames([york, other], types, async () => ['The Big Apple', 'New York']
		.map(name => ({ uri: { value: york.uri }, name: { value: name } })));
	assert.deepEqual(groupByType([york, other], types, names)[0].values.map(value => value.label), ['New York', 'Somewhere (Old)']);
});

/**
 * Lays out the places something is contained in as rows, from most general to most
 * specific. Places which every chain passes through share a row; where the chains
 * differ, each gets a branch of its own.
 *
 * @param {Array<{uri: string, label: string}>} values
 * @param {Array<{child: string, parent: string}>} pairs  containment between the values, direct or transitive
 * @returns {Array<{places: Step[]} | {branches: Step[][]}>}  where a Step is a list of
 *   values, holding more than one only if they contain each other
 */
export function containmentChains(values, pairs) {
	const byUri = new Map(values.map(value => [value.uri, value]));

	// Every place in the set which each place is inside
	const above = new Map([...byUri.keys()].map(uri => [uri, new Set()]));
	for (const { child, parent } of pairs) {
		if (child !== parent && byUri.has(parent)) above.get(child)?.add(parent);
	}
	for (const [via, further] of above) {
		for (const set of above.values()) {
			if (set.has(via)) further.forEach(uri => set.add(uri));
		}
	}

	// Places which contain each other make up a single step
	const stepOf = new Map();
	for (const uri of byUri.keys()) {
		if (stepOf.has(uri)) continue;
		const loop = [uri, ...[...above.get(uri)].filter(other => other !== uri && above.get(other).has(uri))];
		const step = loop.map(member => byUri.get(member)).sort(byLabel);
		loop.forEach(member => stepOf.set(member, step));
	}
	const steps = [...new Set(stepOf.values())];
	const isInside = (child, parent) => child !== parent && above.get(child[0].uri).has(parent[0].uri);

	// Only direct links
	const children = new Map(steps.map(step => [step, steps.filter(child =>
		isInside(child, step) && !steps.some(between => isInside(child, between) && isInside(between, step))
	)]));

	const paths = [];
	const walk = path => {
		const next = children.get(path.at(-1));
		if (next.length === 0) paths.push(path);
		next.forEach(child => walk([...path, child]));
	};
	steps.filter(step => !steps.some(parent => isInside(step, parent))).forEach(root => walk([root]));

	const shared = (paths[0] ?? []).filter(step => paths.every(path => path.includes(step)));
	const rows = [];
	for (let i = 0; i <= shared.length; i++) {
		// The stretches of path between the previous shared place and this one
		const branches = new Map();
		for (const path of paths) {
			const start = i === 0 ? 0 : path.indexOf(shared[i - 1]) + 1;
			const end = i === shared.length ? path.length : path.indexOf(shared[i]);
			const branch = path.slice(start, end);
			if (branch.length > 0) branches.set(branch.map(step => step[0].uri).join(' '), branch);
		}
		if (branches.size > 0) rows.push({ branches: [...branches.values()].sort(byBranch) });
		if (i < shared.length) {
			const last = rows.at(-1);
			if (last?.places) last.places.push(shared[i]);
			else rows.push({ places: [shared[i]] });
		}
	}
	return rows;
}

const sortKey = value => value.label.replace(/[^\p{L}\p{N}]/gu, '');

function byLabel(a, b) {
	return sortKey(a).localeCompare(sortKey(b));
}

function byBranch(a, b) {
	for (let i = 0; i < Math.min(a.length, b.length); i++) {
		const order = byLabel(a[i][0], b[i][0]);
		if (order !== 0) return order;
	}
	return a.length - b.length;
}

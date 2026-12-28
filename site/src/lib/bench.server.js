// All numbers on the site come straight from the benchmarks' results.
import server from '../../../bench/results/2026-12-21-1gib.jsonl?raw';
import s3 from '../../../bench/results/2026-12-28-s3-1gib.jsonl?raw';
import s3Before from '../../../bench/results/2026-12-27-s3-1gib-dsync-0.3.0.jsonl?raw';
import s3InTurns from '../../../bench/results/2026-12-28-s3-1gib-dsync-in-turns.jsonl?raw';

/** The published files, also served as they are. */
export const files = {
	'2026-12-21-1gib.jsonl': server,
	'2026-12-28-s3-1gib.jsonl': s3,
	'2026-12-27-s3-1gib-dsync-0.3.0.jsonl': s3Before,
	'2026-12-28-s3-1gib-dsync-in-turns.jsonl': s3InTurns
};

/** What was measured, and when. */
export const measured = {
	server: 'dsync 0.2.0, 21 December 2026',
	s3: 'dsync 0.4.2 (28 December 2026) and 0.3.0 (27 December)'
};

const parse = (text) =>
	text
		.trim()
		.split('\n')
		.map((line) => JSON.parse(line));

const SERVER_TOOLS = [
	['dsync', 'dsync'],
	['dsync-ssh', 'dsync over SSH'],
	['rsync', 'rsync'],
	['rsync-z', 'rsync -z'],
	['mutagen', 'mutagen'],
	['rclone', 'rclone']
];
const S3_TOOLS = [
	['dsync', 'dsync 0.4.2'],
	['dsync-0.3.0', 'dsync 0.3.0'],
	['aws', 'aws s3 sync'],
	['aws-crt', 'aws with CRT'],
	['aws-cp', 'aws s3 cp'],
	['s5cmd', 's5cmd'],
	['rclone', 'rclone']
];
const LINK_TOOLS = [
	['dsync', 'dsync 0.4.2'],
	['dsync-0.3.0', 'dsync 0.3.0'],
	['aria2', 'aria2'],
	['aria2-x10', 'aria2 -x10'],
	['wget', 'wget'],
	['curl', 'curl']
];
const CASES = ['video/full', 'csv/full', 'video/delta', 'csv/delta'];

function median(values) {
	const v = values.sort((a, b) => a - b);
	const middle = v.length >> 1;
	return v.length % 2 ? v[middle] : (v[middle - 1] + v[middle]) / 2;
}

/** The medians of every tool's runs. */
function summary(rows, tools, direction, which) {
	const [dataset, phase] = which.split('/');
	return tools.flatMap(([tool, label]) => {
		const runs = rows.filter(
			(r) => r.tool === tool && r.dataset === dataset && r.direction === direction && r.phase === phase
		);
		if (!runs.length) return [];
		const failed = runs.find((r) => !r.ok || r.exit !== 0);
		if (failed) throw new Error(`failed run in results: ${failed.key}`);
		// Where the versions of dsync were measured in turns, that counts for the time.
		const inTurns = runs.filter((r) => r.inTurns);
		const others = runs.filter((r) => !r.inTurns);
		const of = (value, from = others) => median(from.map(value));
		const timed = inTurns.length ? inTurns : others;
		const wire = (r) => (direction === 'push' ? r.server.net_rx : r.server.net_tx) / 1e6;
		return [
			{
				label,
				ours: tool.startsWith('dsync'),
				time: of((r) => r.wall_s, timed),
				clientMemory: of((r) => r.client.peak_ws_mb ?? r.client.peak_rss_mb),
				// Nobody can measure this for a storage or a web server.
				serverMemory: runs[0].server && of((r) => r.server.peak_rss_mb),
				cpu: of((r) => r.client.cpu_s + (r.server?.cpu_s ?? 0), timed),
				wire: of((r) => r.wire_mb ?? wire(r))
			}
		];
	});
}

function set(rows, tools, cases) {
	const direction = (d) => Object.fromEntries(cases.map((c) => [c, summary(rows, tools, d, c)]));
	return { push: direction('push'), pull: direction('pull') };
}

const s3Rows = [
	...parse(s3),
	...parse(s3Before).map((r) => ({ ...r, tool: 'dsync-0.3.0' })),
	...parse(s3InTurns).map((r) => ({
		...r,
		tool: r.version === '0.3.0' ? 'dsync-0.3.0' : 'dsync',
		inTurns: true
	}))
];

export const bench = {
	server: set(parse(server), SERVER_TOOLS, CASES),
	s3: set(s3Rows, S3_TOOLS, [...CASES, 'noise/full', 'noise/delta']),
	link: summary(s3Rows, LINK_TOOLS, 'pull', 'link/full')
};

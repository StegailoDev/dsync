// All numbers on the site come straight from the benchmarks' results.
import server from '../../../bench/results/2026-12-21-1gib.jsonl?raw';
import s3 from '../../../bench/results/2026-12-28-s3-1gib.jsonl?raw';
import older from '../../../bench/results/2026-12-28-s3-1gib-older-dsync.jsonl?raw';

/** The published files, also served as they are. */
export const files = {
	'2026-12-21-1gib.jsonl': server,
	'2026-12-28-s3-1gib.jsonl': s3,
	'2026-12-28-s3-1gib-older-dsync.jsonl': older
};

/** The version in `s3`. Its predecessors are in `older`. */
const CURRENT = '0.4.2';

/** What was measured, and when. */
export const measured = {
	server: 'dsync 0.2.0, 21 December 2026',
	s3: `dsync ${CURRENT}, 28 December 2026`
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
	['dsync', 'dsync'],
	['aws', 'aws s3 sync'],
	['aws-crt', 'aws with CRT'],
	['aws-cp', 'aws s3 cp'],
	['s5cmd', 's5cmd'],
	['rclone', 'rclone']
];
const LINK_TOOLS = [
	['dsync', 'dsync'],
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
		const of = (value) => median(runs.map(value));
		const wire = (r) => (direction === 'push' ? r.server.net_rx : r.server.net_tx) / 1e6;
		return [
			{
				label,
				ours: tool.startsWith('dsync') || tool === CURRENT,
				time: of((r) => r.wall_s),
				clientMemory: of((r) => r.client.peak_ws_mb ?? r.client.peak_rss_mb),
				// Nobody can measure this for a storage or a web server.
				serverMemory: runs[0].server && of((r) => r.server.peak_rss_mb),
				cpu: of((r) => r.client.cpu_s + (r.server?.cpu_s ?? 0)),
				wire: of((r) => r.wire_mb ?? wire(r))
			}
		];
	});
}

function set(rows, tools, cases) {
	const direction = (d) => Object.fromEntries(cases.map((c) => [c, summary(rows, tools, d, c)]));
	return { push: direction('push'), pull: direction('pull') };
}

const s3Rows = parse(s3);

/** dsync's own runs with S3, as if every version was a tool. The oldest first. */
const versionRows = [
	...parse(older),
	...s3Rows.filter((r) => r.tool === 'dsync').map((r) => ({ ...r, version: CURRENT }))
].map((r) => ({ ...r, tool: r.version }));
const VERSIONS = [...new Set(versionRows.map((r) => r.version))].map((v) => [v, `dsync ${v}`]);

export const bench = {
	server: set(parse(server), SERVER_TOOLS, CASES),
	s3: set(s3Rows, S3_TOOLS, [...CASES, 'noise/full', 'noise/delta']),
	versions: set(versionRows, VERSIONS, CASES),
	link: summary(s3Rows, LINK_TOOLS, 'pull', 'link/full')
};

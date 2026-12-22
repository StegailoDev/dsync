// All numbers on the site come straight from the benchmark's results.
import quiet from '../../../bench/results/2026-12-21-quiet-server.jsonl?raw';
import busy from '../../../bench/results/2026-12-21-busy-server-pull.jsonl?raw';

/** The published files, also served as they are. */
export const files = {
	'2026-12-21-quiet-server.jsonl': quiet,
	'2026-12-21-busy-server-pull.jsonl': busy
};

const parse = (text) =>
	text
		.trim()
		.split('\n')
		.map((line) => JSON.parse(line));

const TOOLS = [
	['dsync', 'dsync'],
	['dsync-ssh', 'dsync over SSH'],
	['rsync', 'rsync'],
	['rsync-z', 'rsync -z'],
	['mutagen', 'mutagen'],
	['rclone', 'rclone']
];
const CASES = ['video/full', 'csv/full', 'video/delta', 'csv/delta'];

function runs(rows, direction, which) {
	const [dataset, phase] = which.split('/');
	return TOOLS.flatMap(([tool, label]) => {
		const r = rows.find((r) => r.key === `${tool}/${dataset}/${direction}/${phase}`);
		if (!r) return [];
		if (!r.ok || r.exit !== 0) throw new Error(`failed run in results: ${r.key}`);
		return [
			{
				label,
				ours: tool.startsWith('dsync'),
				time: r.wall_s,
				clientMemory: r.client.peak_ws_mb ?? r.client.peak_rss_mb,
				serverMemory: r.server.peak_rss_mb,
				cpu: r.client.cpu_s + r.server.cpu_s,
				wire: (direction === 'push' ? r.server.net_rx : r.server.net_tx) / 1e6
			}
		];
	});
}

const set = (rows, direction) => Object.fromEntries(CASES.map((c) => [c, runs(rows, direction, c)]));

export const bench = { push: set(parse(quiet), 'push'), pull: set(parse(busy), 'pull') };

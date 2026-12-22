// All numbers on the site come straight from the benchmark's results.
import results from '../../../bench/results/2026-12-21-1gib.jsonl?raw';

/** The published files, also served as they are. */
export const files = { '2026-12-21-1gib.jsonl': results };

const rows = results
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

function median(values) {
	const v = values.sort((a, b) => a - b);
	const middle = v.length >> 1;
	return v.length % 2 ? v[middle] : (v[middle - 1] + v[middle]) / 2;
}

/** The medians of every tool's runs. */
function summary(direction, which) {
	const [dataset, phase] = which.split('/');
	return TOOLS.flatMap(([tool, label]) => {
		const runs = rows.filter(
			(r) => r.tool === tool && r.dataset === dataset && r.direction === direction && r.phase === phase
		);
		if (!runs.length) return [];
		const failed = runs.find((r) => !r.ok || r.exit !== 0);
		if (failed) throw new Error(`failed run in results: ${failed.key}`);
		const of = (value) => median(runs.map(value));
		return [
			{
				label,
				ours: tool.startsWith('dsync'),
				time: of((r) => r.wall_s),
				clientMemory: of((r) => r.client.peak_ws_mb ?? r.client.peak_rss_mb),
				serverMemory: of((r) => r.server.peak_rss_mb),
				cpu: of((r) => r.client.cpu_s + r.server.cpu_s),
				wire: of((r) => (direction === 'push' ? r.server.net_rx : r.server.net_tx) / 1e6)
			}
		];
	});
}

const set = (direction) => Object.fromEntries(CASES.map((c) => [c, summary(direction, c)]));

export const bench = { push: set('push'), pull: set('pull') };

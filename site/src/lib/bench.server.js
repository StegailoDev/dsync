// The numbers on the front page come straight from the benchmark's results.
import quiet from '../../../bench/results/2026-12-21-quiet-server.jsonl?raw';
import busy from '../../../bench/results/2026-12-21-busy-server-pull.jsonl?raw';

const parse = (text) =>
	text
		.trim()
		.split('\n')
		.map((line) => JSON.parse(line));

const TOOLS = [
	['dsync', 'dsync'],
	['dsync-ssh', 'dsync through SSH'],
	['rsync', 'rsync'],
	['rsync-z', 'rsync -z'],
	['mutagen', 'mutagen'],
	['rclone', 'rclone']
];

function runs(rows, direction, dataset, phase) {
	return TOOLS.flatMap(([tool, label]) => {
		const r = rows.find((r) => r.key === `${tool}/${dataset}/${direction}/${phase}`);
		if (!r) return [];
		if (!r.ok || r.exit !== 0) throw new Error(`failed run in results: ${r.key}`);
		return [{ label, ours: tool.startsWith('dsync'), seconds: r.wall_s }];
	}).sort((a, b) => a.seconds - b.seconds);
}

const set = (rows, direction) => ({
	'video/full': runs(rows, direction, 'video', 'full'),
	'video/delta': runs(rows, direction, 'video', 'delta'),
	'csv/full': runs(rows, direction, 'csv', 'full'),
	'csv/delta': runs(rows, direction, 'csv', 'delta')
});

export const bench = { push: set(parse(quiet), 'push'), pull: set(parse(busy), 'pull') };

import { bench, files, measured } from '#lib/bench.server.js';
import { benchmarkText } from '#lib/docs.server.js';

export const load = () => ({
	bench,
	measured,
	files: Object.entries(files).map(([name, text]) => ({ name, runs: text.trim().split('\n').length })),
	text: benchmarkText('What to make of it', 'Method', 'Run it yourself')
});

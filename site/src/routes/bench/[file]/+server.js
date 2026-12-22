import { files } from '#lib/bench.server.js';

export const prerender = true;
export const trailingSlash = 'never';
export const entries = () => Object.keys(files).map((file) => ({ file }));

export const GET = ({ params }) =>
	new Response(files[params.file], { headers: { 'Content-Type': 'application/x-ndjson' } });

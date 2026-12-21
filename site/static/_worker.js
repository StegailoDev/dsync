// Serves this project's GitHub releases from the website's own address:
//
//   /releases.json      the latest releases, their files and checksums
//   /dl/latest          the tag of the newest stable release, as text
//   /dl/vX.Y.Z/FILE     a file of a release
//
// It reads GitHub's public pages rather than its API, which allows only a few
// anonymous requests per hour and address.

const REPO = 'StegailoDev/dsync';
const TAG = /^v\d[\w.+-]*$/;
const FILE = /^\w[\w.+-]*$/;

/** Fetches a page of the repository; Cloudflare keeps good answers for `ttl` seconds. */
function github(env, path, ttl, init = {}) {
	return fetch(`${env.GITHUB ?? 'https://github.com'}/${REPO}/${path}`, {
		...init,
		headers: { 'User-Agent': 'dsync-website' },
		cf: { cacheEverything: true, cacheTtlByStatus: { '200-399': ttl, '400-599': 0 } }
	});
}

const text = (body, status = 200, maxAge = 0) =>
	new Response(body + '\n', {
		status,
		headers: { 'Content-Type': 'text/plain; charset=utf-8', 'Cache-Control': `public, max-age=${maxAge}` }
	});

async function latest(env) {
	const answer = await github(env, 'releases/latest', 60, { redirect: 'manual' });
	const tag = decodeURIComponent(answer.headers.get('Location')?.match(/\/releases\/tag\/([^/?#]+)$/)?.[1] ?? '');
	if (TAG.test(tag)) return text(tag, 200, 60);
	return answer.status < 500 ? text('there is no release yet', 404) : text('GitHub does not answer', 502);
}

async function releases(env) {
	const feed = await github(env, 'releases.atom', 300);
	if (!feed.ok && feed.status !== 404) return text('GitHub does not answer', 502);
	const entries = feed.ok ? (await feed.text()).split('<entry>').slice(1) : [];
	const found = await Promise.all(
		entries.map(async (entry) => {
			const tag = entry.match(/<id>[^<]*\/([^/<]+)<\/id>/)?.[1] ?? '';
			if (!TAG.test(tag)) return null;
			// Tags without a release are in the feed too, but have no such file.
			const sums = await github(env, `releases/download/${tag}/SHA256SUMS`, 300);
			if (!sums.ok) return null;
			const files = [...(await sums.text()).matchAll(/^([0-9a-f]{64}) [ *](\S+)$/gm)]
				.filter(([, , name]) => FILE.test(name))
				.map(([, sha256, name]) => ({ name, sha256, url: `/dl/${tag}/${name}` }));
			return {
				version: tag.slice(1),
				tag,
				date: entry.match(/<updated>([^<]+)</)?.[1] ?? null,
				notes: `https://github.com/${REPO}/releases/tag/${tag}`,
				files
			};
		})
	);
	return Response.json(found.filter(Boolean), { headers: { 'Cache-Control': 'public, max-age=300' } });
}

async function download(env, tag, file) {
	const answer = await github(env, `releases/download/${tag}/${file}`, 86400);
	if (!answer.ok) {
		await answer.body?.cancel();
		return answer.status === 404 ? text('no such file', 404) : text('GitHub does not answer', 502);
	}
	const headers = new Headers({
		'Content-Type': /(\.sha256|SHA256SUMS)$/.test(file) ? 'text/plain; charset=utf-8' : 'application/octet-stream',
		'Cache-Control': 'public, max-age=3600',
		'X-Content-Type-Options': 'nosniff'
	});
	const length = answer.headers.get('Content-Length');
	if (length && !answer.headers.get('Content-Encoding')) headers.set('Content-Length', length);
	return new Response(answer.body, { headers });
}

export default {
	async fetch(request, env) {
		const { pathname } = new URL(request.url);
		const asset = pathname.match(/^\/dl\/([^/]+)\/([^/]+)$/);
		const ours = pathname === '/releases.json' || pathname.startsWith('/dl/');
		if (!ours) return env.ASSETS.fetch(request);
		if (request.method !== 'GET' && request.method !== 'HEAD') return text('only GET is allowed', 405);
		try {
			if (pathname === '/releases.json') return await releases(env);
			if (pathname === '/dl/latest') return await latest(env);
			if (asset && TAG.test(asset[1]) && FILE.test(asset[2])) return await download(env, asset[1], asset[2]);
		} catch {
			return text('GitHub does not answer', 502);
		}
		return text('no such file', 404);
	}
};

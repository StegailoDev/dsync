import { slugs } from '#lib/docs.server.js';
import { SITE } from '#lib/site.js';

export const prerender = true;
export const trailingSlash = 'never';

const PAGES = ['/', '/benchmarks/', '/releases/', ...slugs.map((slug) => `/docs/${slug}/`)];

export const GET = () =>
	new Response(
		`<?xml version="1.0" encoding="UTF-8"?>
<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
${PAGES.map((path) => `\t<url><loc>${SITE}${path}</loc></url>`).join('\n')}
</urlset>
`,
		{ headers: { 'Content-Type': 'application/xml' } }
	);

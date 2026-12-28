import { menu, texts } from '#lib/docs.server.js';
import { REPO, SITE } from '#lib/site.js';

export const prerender = true;
export const trailingSlash = 'never';

/** What a language model needs to use dsync, see https://llmstxt.org */
export const GET = () => {
	// Links between the pages lead to the website from here.
	const pages = texts('getting-started', 'cli', 'automation')
		// Not the comments in code.
		.replace(/^```.*?^```|^#/gms, (found) => (found === '#' ? '##' : found))
		.replace(/\]\(([\w-]+)\.md(#[^)]*)?\)/g, (_, slug, anchor = '') =>
			slug === 'benchmarks' ? `](${SITE}/benchmarks/${anchor})` : `](${SITE}/docs/${slug}/${anchor})`
		)
		.replace(/\]\(#/g, `](${SITE}/docs/cli/#`);
	return new Response(
		`# dsync

> Fast, verified file synchronization for Linux and Windows. Copies files and directories
> to another machine over SSH, to S3 or from the web, and next time only what has changed.

${menu.map(({ slug, title }) => `- [${title}](${SITE}/docs/${slug}/)`).join('\n')}
- [Benchmarks](${SITE}/benchmarks/)
- [Source code](${REPO})

${pages}
`,
		{ headers: { 'Content-Type': 'text/plain; charset=utf-8' } }
	);
};

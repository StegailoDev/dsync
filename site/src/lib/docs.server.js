import { resolve } from '$app/paths';
import { Marked } from 'marked';
import { highlight } from './highlight.server.js';
import { REPO } from './site.js';

const files = import.meta.glob('../../../docs/*.md', { query: '?raw', import: 'default', eager: true });

/** The pages in the menu's order, with what search engines show about them. */
const ABOUT = {
	'getting-started': 'Install dsync on Linux and Windows, send the first directory to another machine and get it back.',
	cli: 'All options of the dsync command: what is copied, compared and deleted, how the two sides connect, and exit codes.',
	automation: 'Run dsync from scripts, CI and AI agents: one JSON object per line, exit codes, stable error codes and recipes.',
	rust: 'Use dsync from a Rust program: add the crate, sync directories, follow the progress and handle errors.',
	c: 'Use dsync from C, Python and other languages through its C library: build, link, call.',
	'how-it-works': 'How dsync works inside: QUIC over UDP, TCP or SSH, several connections, content-defined chunks, safe replacement of files.'
};
const ORDER = Object.keys(ABOUT);
/** Has a page of its own, with charts. */
const BENCHMARKS = 'benchmarks';

const sources = Object.fromEntries(
	Object.entries(files).map(([path, text]) => [path.split('/').pop().replace('.md', ''), text])
);
for (const slug of Object.keys(sources)) {
	if (slug !== BENCHMARKS && !ORDER.includes(slug)) throw new Error(`docs/${slug}.md is missing from the site's menu`);
}

const plain = (s) => s.replace(/`/g, '');
const titleOf = (slug) => plain(sources[slug].match(/^# (.+)$/m)[1]);
/** The anchor GitHub gives a heading, so links work in both places. */
const anchor = (text) =>
	plain(text)
		.toLowerCase()
		.replace(/[^\p{L}\p{N}\s-]/gu, '')
		.trim()
		.replace(/\s/g, '-');

export const slugs = ORDER;
export const menu = ORDER.map((slug) => ({ slug, title: titleOf(slug) }));

const address = (slug) =>
	(slug === BENCHMARKS ? resolve('/benchmarks') : resolve('/docs/[slug]', { slug })) + '/';

function toHtml(slug, source) {
	const sections = [];
	const marked = new Marked({
		renderer: {
			heading({ tokens, depth, text }) {
				const id = anchor(text);
				if (depth === 2) sections.push({ id, title: plain(text) });
				return `<h${depth} id="${id}">${this.parser.parseInline(tokens)}</h${depth}>\n`;
			},
			code({ text, lang }) {
				return highlight(text, lang);
			},
			link({ href, tokens }) {
				const page = href.match(/^([\w-]+)\.md(#.*)?$/);
				if (page) {
					if (!sources[page[1]]) throw new Error(`docs/${slug}.md links to missing ${href}`);
					href = address(page[1]) + (page[2] ?? '');
				} else if (!/^(https?:|#)/.test(href)) {
					throw new Error(`docs/${slug}.md: use a full URL (${REPO}/...) for ${href}`);
				}
				return `<a href="${href}">${this.parser.parseInline(tokens)}</a>`;
			}
		},
		hooks: {
			postprocess: (html) =>
				html.replace(/<table>/g, '<div class="table"><table>').replace(/<\/table>/g, '</table></div>')
		}
	});
	return { html: marked.parse(source), sections };
}

/** Some pages as they are written, for programs that read text. */
export const texts = (...slugs) => slugs.map((slug) => sources[slug].trim()).join('\n\n');

export const render = (slug) => ({ slug, title: titleOf(slug), description: ABOUT[slug], ...toHtml(slug, sources[slug]) });

/** Some sections of docs/benchmarks.md; its tables are charts on the site. */
export function benchmarkText(...titles) {
	const parts = sources[BENCHMARKS].split(/^(?=## )/m);
	return Object.fromEntries(
		titles.map((title) => {
			const part = parts.find((p) => p.startsWith(`## ${title}\n`));
			if (!part) throw new Error(`docs/benchmarks.md has no section ${title}`);
			return [title, toHtml(BENCHMARKS, part).html];
		})
	);
}

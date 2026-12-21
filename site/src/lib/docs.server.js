import { resolve } from '$app/paths';
import { Marked } from 'marked';
import { REPO } from './site.js';

const files = import.meta.glob('../../../docs/*.md', { query: '?raw', import: 'default', eager: true });

const ORDER = ['getting-started', 'cli', 'rust', 'c', 'how-it-works', 'benchmarks'];

const sources = Object.fromEntries(
	Object.entries(files).map(([path, text]) => [path.split('/').pop().replace('.md', ''), text])
);
for (const slug of Object.keys(sources)) {
	if (!ORDER.includes(slug)) throw new Error(`docs/${slug}.md is missing from the site's menu`);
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

export function render(slug) {
	const sections = [];
	const marked = new Marked({
		renderer: {
			heading({ tokens, depth, text }) {
				const id = anchor(text);
				if (depth === 2) sections.push({ id, title: plain(text) });
				return `<h${depth} id="${id}">${this.parser.parseInline(tokens)}</h${depth}>\n`;
			},
			link({ href, tokens }) {
				const page = href.match(/^([\w-]+)\.md(#.*)?$/);
				if (page) {
					if (!sources[page[1]]) throw new Error(`docs/${slug}.md links to missing ${href}`);
					href = resolve('/docs/[slug]', { slug: page[1] }) + '/' + (page[2] ?? '');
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
	return { slug, title: titleOf(slug), html: marked.parse(sources[slug]), sections };
}

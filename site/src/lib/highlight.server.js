// Colours code at build time; nothing of this reaches the browser.
import { createHighlighter } from 'shiki';

const highlighter = await createHighlighter({
	themes: ['github-light', 'github-dark'],
	langs: ['sh', 'powershell', 'rust', 'c', 'python', 'toml', 'json']
});

export const highlight = (code, lang) =>
	highlighter.codeToHtml(code, {
		lang: highlighter.getLoadedLanguages().includes(lang) ? lang : 'text',
		themes: { light: 'github-light', dark: 'github-dark' },
		defaultColor: 'light-dark()'
	});

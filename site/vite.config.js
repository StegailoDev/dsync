import adapter from '@sveltejs/adapter-static';
import { sveltekit } from '@sveltejs/kit/vite';
import { defineConfig } from 'vite';

export default defineConfig({
	plugins: [
		sveltekit({
			adapter: adapter({ fallback: '404.html' }),
			// GitHub Pages serves the site below /<repository>.
			paths: { base: process.env.BASE_PATH ?? '' }
		})
	],
	// docs/ and bench/results/ live outside the site.
	server: { fs: { allow: ['..'] } }
});

<script>
	import '../app.css';
	import { resolve } from '$app/paths';
	import { REPO } from '#lib/site.js';

	let { children } = $props();
	const docs = resolve('/docs/[slug]', { slug: 'getting-started' }) + '/';
	const releases = resolve('/releases') + '/';
	const bench = resolve('/docs/[slug]', { slug: 'benchmarks' }) + '/';
</script>

<header>
	<a class="logo" href={resolve('/')}>dsync</a>
	<nav aria-label="Main">
		<a href={docs}>Docs</a>
		<a href={releases}>Releases</a>
		<a href={bench}>Benchmarks</a>
		<a href={REPO}>GitHub</a>
	</nav>
</header>

{@render children()}

<footer>
	<p>dsync is free software under the MIT license.</p>
	<nav aria-label="Footer">
		<a href={docs}>Docs</a>
		<a href={releases}>Releases</a>
		<a href="{REPO}/issues">Report a problem</a>
	</nav>
</footer>

<style>
	header,
	footer {
		display: flex;
		flex-wrap: wrap;
		align-items: center;
		justify-content: space-between;
		gap: 4px 24px;
		padding: 8px max(5vw, 18px);
	}
	header {
		background: var(--field);
		color: var(--on-field);
	}
	header a {
		color: inherit;
	}
	header a:focus-visible {
		outline-color: var(--on-field);
	}
	.logo {
		font-size: 25px;
		font-stretch: 125%;
		font-weight: 850;
		letter-spacing: -0.03em;
		text-decoration: none;
	}
	nav {
		display: flex;
		gap: 20px;
	}
	nav a,
	.logo {
		display: inline-flex;
		align-items: center;
		min-height: 44px;
	}
	nav a {
		font-weight: 550;
		text-decoration: none;
	}
	nav a:hover {
		text-decoration: underline;
	}
	footer {
		background: #15140f;
		color: #f4f1e4;
		border-top: 1px solid var(--line);
		padding-block: 28px;
		font-size: 16px;
	}
	footer a {
		color: var(--field);
	}
</style>

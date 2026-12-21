<script>
	import { resolve } from '$app/paths';
	import { REPO } from '#lib/site.js';

	let { data } = $props();
	const link = (slug) => resolve('/docs/[slug]', { slug }) + '/';
	const index = $derived(data.menu.findIndex((m) => m.slug === data.page.slug));
	const next = $derived(data.menu[index + 1]);
</script>

<svelte:head>
	<title>{data.page.title} · dsync</title>
	<meta name="description" content="{data.page.title}: documentation of dsync, fast file sync over QUIC." />
</svelte:head>

<div class="docs">
	<nav aria-label="Documentation">
		{#each data.menu as m (m.slug)}
			<a href={link(m.slug)} aria-current={m.slug === data.page.slug ? 'page' : undefined}>{m.title}</a>
			{#if m.slug === data.page.slug}
				<ul>
					{#each data.page.sections as s (s.id)}
						<li><a href="#{s.id}">{s.title}</a></li>
					{/each}
				</ul>
			{/if}
		{/each}
	</nav>
	<main>
		<!-- Our own files from docs/, rendered at build time. -->
		{@html data.page.html}
		<p class="end">
			{#if next}<a href={link(next.slug)}>Next: {next.title}</a>{/if}
			<a href="{REPO}/edit/master/docs/{data.page.slug}.md">Edit this page</a>
		</p>
	</main>
</div>

<style>
	.docs {
		display: grid;
		grid-template-columns: 220px minmax(0, 760px);
		gap: 32px clamp(32px, 6vw, 88px);
		padding: 40px max(5vw, 18px) 72px;
		min-height: 80vh;
		align-items: start;
	}
	nav {
		position: sticky;
		top: 24px;
		font-size: 16px;
	}
	nav a {
		display: flex;
		align-items: center;
		min-height: 40px;
		color: inherit;
		text-decoration: none;
	}
	nav a:hover {
		text-decoration: underline;
	}
	nav a[aria-current] {
		font-weight: 700;
		background: var(--field);
		color: var(--on-field);
		padding: 0 12px;
		margin-left: -12px;
	}
	ul {
		list-style: none;
		margin: 4px 0 10px;
		padding: 0;
	}
	li a {
		min-height: 32px;
		color: var(--soft);
		font-size: 15px;
	}
	main :global(h1) {
		font-size: clamp(32px, 4vw, 44px);
		margin-bottom: 24px;
	}
	main :global(h2) {
		font-size: 27px;
		margin: 48px 0 14px;
	}
	main :global(h3) {
		font-size: 20px;
		margin: 32px 0 10px;
	}
	main :global(:is(p, ul, pre, .table)) {
		margin: 0 0 18px;
	}
	main :global(ul) {
		padding-left: 1.2em;
	}
	main :global(li) {
		margin-bottom: 8px;
	}
	main :global(:not(pre) > code) {
		background: var(--panel);
		padding: 2px 5px;
	}
	main :global(.table) {
		overflow-x: auto;
	}
	main :global(table) {
		border-collapse: collapse;
		width: 100%;
		font-size: 16px;
	}
	main :global(:is(th, td)) {
		text-align: left;
		vertical-align: top;
		padding: 9px 18px 9px 0;
		border-bottom: 1px solid var(--line);
		font-variant-numeric: tabular-nums;
	}
	main :global(td:first-child code) {
		overflow-wrap: normal;
	}
	.end {
		display: flex;
		flex-wrap: wrap;
		justify-content: space-between;
		gap: 8px 24px;
		margin-top: 56px !important;
		padding-top: 18px;
		border-top: 1px solid var(--line);
	}
	@media (max-width: 860px) {
		.docs {
			grid-template-columns: minmax(0, 1fr);
			padding-top: 20px;
		}
		nav {
			position: static;
			display: flex;
			flex-wrap: wrap;
			gap: 0 20px;
			border-bottom: 1px solid var(--line);
			padding-bottom: 12px;
		}
		nav a[aria-current] {
			margin-left: 0;
		}
		ul {
			display: none;
		}
	}
</style>

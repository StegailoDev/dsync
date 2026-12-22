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

<div class="docs wrap">
	<nav aria-label="Documentation">
		{#each data.menu as m (m.slug)}
			<a href={link(m.slug)} aria-current={m.slug === data.page.slug ? 'page' : undefined}>{m.title}</a>
		{/each}
	</nav>
	<main class="prose">
		<!-- Our own files from docs/, rendered at build time. -->
		{@html data.page.html}
		<p class="end">
			{#if next}<a href={link(next.slug)}>Next: {next.title}</a>{/if}
			<a href="{REPO}/edit/master/docs/{data.page.slug}.md">Edit this page</a>
		</p>
	</main>
	<aside aria-label="On this page">
		<p>On this page</p>
		{#each data.page.sections as s (s.id)}
			<a href="#{s.id}">{s.title}</a>
		{/each}
	</aside>
</div>

<style>
	.docs {
		display: grid;
		grid-template-columns: 180px minmax(0, 1fr) 180px;
		gap: 32px clamp(28px, 4vw, 56px);
		padding-block: 44px 96px;
		min-height: 80vh;
		align-items: start;
	}
	nav,
	aside {
		position: sticky;
		top: 92px;
		display: grid;
		font-size: 15px;
	}
	:is(nav, aside) a {
		display: flex;
		align-items: center;
		min-height: 36px;
		color: var(--soft);
		text-decoration: none;
		line-height: 1.35;
	}
	:is(nav, aside) a:hover {
		color: var(--ink);
	}
	nav a[aria-current] {
		color: var(--accent);
		font-weight: 550;
	}
	aside {
		font-size: 14px;
	}
	aside p {
		font-weight: 550;
		padding-block: 6px;
	}
	aside a {
		min-height: 32px;
	}
	.end {
		display: flex;
		flex-wrap: wrap;
		justify-content: space-between;
		gap: 8px 24px;
		margin: 56px 0 0;
		padding-top: 18px;
		border-top: 1px solid var(--line);
	}
	@media (max-width: 1040px) {
		.docs {
			grid-template-columns: 180px minmax(0, 1fr);
		}
		aside {
			display: none;
		}
	}
	@media (max-width: 760px) {
		.docs {
			grid-template-columns: minmax(0, 1fr);
			padding-top: 12px;
		}
		nav {
			position: static;
			display: flex;
			flex-wrap: wrap;
			gap: 0 20px;
			padding-bottom: 8px;
			border-bottom: 1px solid var(--line);
		}
		nav a {
			min-height: 44px;
		}
	}
</style>

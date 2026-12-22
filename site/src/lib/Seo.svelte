<script>
	// What search engines and link previews read about a page.
	import { page } from '$app/state';
	import { SITE } from './site.js';

	let { title, description, data } = $props();
	const url = $derived(SITE + page.url.pathname);
	const image = `${SITE}/og.png`;
	// "<" must not end the script element early.
	const json = $derived(data && JSON.stringify({ '@context': 'https://schema.org', ...data }).replace(/</g, '\\u003c'));
</script>

<svelte:head>
	<title>{title}</title>
	<meta name="description" content={description} />
	<link rel="canonical" href={url} />
	<meta property="og:type" content="website" />
	<meta property="og:site_name" content="dsync" />
	<meta property="og:title" content={title} />
	<meta property="og:description" content={description} />
	<meta property="og:url" content={url} />
	<meta property="og:image" content={image} />
	<meta property="og:image:width" content="1200" />
	<meta property="og:image:height" content="630" />
	<meta property="og:image:alt" content="dsync: fast file sync for machines that are far apart" />
	<meta name="twitter:card" content="summary_large_image" />
	{#if json}
		{@html `<script type="application/ld+json">${json}</` + 'script>'}
	{/if}
</svelte:head>

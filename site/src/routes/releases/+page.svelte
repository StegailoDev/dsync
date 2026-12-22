<script>
	import { onMount } from 'svelte';
	import Install from '#lib/Install.svelte';
	import Seo from '#lib/Seo.svelte';
	import { RELEASES } from '#lib/site.js';

	let releases = $state(null);
	let failed = $state(false);

	const SYSTEMS = {
		'x86_64-unknown-linux-musl': 'Linux x64',
		'aarch64-unknown-linux-musl': 'Linux ARM64',
		'x86_64-unknown-linux-gnu': 'Linux x64',
		'aarch64-unknown-linux-gnu': 'Linux ARM64',
		'x86_64-pc-windows-msvc': 'Windows x64'
	};
	const NAMES = Object.values(SYSTEMS);
	const order = (f) => (NAMES.includes(f.system) ? NAMES.indexOf(f.system) : NAMES.length);
	/** Groups the archives of a release: the command, the C library. */
	const groups = (r) =>
		[
			['Command', 'dsync-'],
			['C library', 'libdsync-']
		].map(([title, prefix]) => ({
			title,
			files: r.files
				.filter((f) => f.name.startsWith(prefix + r.version))
				.map((f) => {
					const target = f.name.slice(prefix.length + r.version.length + 1).replace(/\.(tar\.gz|zip)$/, '');
					return { ...f, system: SYSTEMS[target] ?? target };
				})
				.sort((a, b) => order(a) - order(b))
		}));
	const date = (iso) =>
		new Date(iso).toLocaleDateString('en-GB', { day: 'numeric', month: 'long', year: 'numeric' });

	onMount(async () => {
		try {
			const answer = await fetch('/releases.json');
			if (!answer.ok) throw new Error(answer.status);
			releases = await answer.json();
		} catch {
			failed = true;
		}
	});
</script>

<Seo
	title="Download dsync for Linux and Windows"
	description="Install dsync with one command, or download any version for Linux and Windows."
/>

<main class="wrap">
	<div>
		<h1>Releases</h1>
		<div class="install"><Install /></div>
		<p class="hint">
			The installer checks the SHA-256 of what it downloads. Read it first if you like:
			<a href="/install.sh">install.sh</a>, <a href="/install.ps1">install.ps1</a>.
		</p>

		{#if failed}
			<p class="state">The list could not be loaded. The same files are <a href={RELEASES}>on GitHub</a>.</p>
		{:else if !releases}
			<p class="state">Loading the list of versions…</p>
		{:else if !releases.length}
			<p class="state">Nothing is released yet.</p>
		{:else}
			{#each releases as r, i (r.tag)}
				<details open={i === 0}>
					<summary>
						<h2>{r.version}</h2>
						{#if r.date}<time datetime={r.date}>{date(r.date)}</time>{/if}
					</summary>
					{#each groups(r) as g (g.title)}
						{#if g.files.length}
							<h3>{g.title}</h3>
							<ul>
								{#each g.files as f (f.name)}
									<li>
										<a href={f.url} download>{f.system}</a>
										<code title={f.sha256}>{f.sha256}</code>
									</li>
								{/each}
							</ul>
						{/if}
					{/each}
					<p class="more">
						<a href={r.notes}>Release notes</a>
						<a href="/dl/{r.tag}/SHA256SUMS">SHA256SUMS</a>
					</p>
				</details>
			{/each}
			<p class="state"><a href={RELEASES}>All versions on GitHub</a></p>
		{/if}
		<noscript><p>The list needs JavaScript. The same files are <a href={RELEASES}>on GitHub</a>.</p></noscript>
	</div>
</main>

<style>
	main {
		min-height: 80vh;
		padding-block: clamp(36px, 6vw, 72px) 96px;
	}
	main > div {
		max-width: 820px;
	}
	.install {
		margin-top: 28px;
	}
	.hint,
	.state,
	noscript p {
		margin-top: 16px;
		color: var(--soft);
	}
	.state {
		margin-top: 48px;
	}
	details {
		border-bottom: 1px solid var(--line);
	}
	.hint + details {
		margin-top: 40px;
		border-top: 1px solid var(--line);
	}
	summary {
		display: flex;
		align-items: baseline;
		gap: 16px;
		padding: 18px 0;
		cursor: pointer;
		list-style: none;
	}
	summary::-webkit-details-marker {
		display: none;
	}
	summary::after {
		content: '+';
		margin-left: auto;
		font-size: 24px;
		line-height: 1;
	}
	details[open] summary::after {
		content: '−';
	}
	h2 {
		font-size: 25px;
	}
	time {
		color: var(--soft);
	}
	h3 {
		font-size: 17px;
		margin: 8px 0 4px;
	}
	ul {
		list-style: none;
		margin: 0 0 20px;
		padding: 0;
	}
	li {
		display: grid;
		grid-template-columns: 130px minmax(0, 1fr);
		align-items: center;
		min-height: 40px;
	}
	li code {
		overflow: hidden;
		text-overflow: ellipsis;
		white-space: nowrap;
		color: var(--soft);
	}
	.more {
		display: flex;
		gap: 24px;
		padding-bottom: 24px;
	}
</style>

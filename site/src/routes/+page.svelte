<script>
	import { resolve } from '$app/paths';
	import Bars from '#lib/Bars.svelte';
	import Install from '#lib/Install.svelte';
	import Seo from '#lib/Seo.svelte';
	import { AUTHOR, REPO, SITE, seconds } from '#lib/site.js';

	const ABOUT = {
		'@type': 'SoftwareApplication',
		name: 'dsync',
		description: 'Fast file sync for machines that are far apart',
		url: `${SITE}/`,
		image: `${SITE}/icon-512.png`,
		applicationCategory: 'UtilitiesApplication',
		operatingSystem: 'Linux, Windows',
		license: `${REPO}/blob/master/LICENSE`,
		downloadUrl: `${SITE}/releases/`,
		sameAs: REPO,
		offers: { '@type': 'Offer', price: 0, priceCurrency: 'USD' },
		author: { '@type': 'Person', ...AUTHOR }
	};

	let { data } = $props();
	const doc = (slug) => resolve('/docs/[slug]', { slug }) + '/';
	const benchmarks = resolve('/benchmarks') + '/';

	const DIRECTIONS = [
		['push', 'Upload'],
		['pull', 'Download']
	];
	const CASES = [
		['video/full', '5 GiB video'],
		['csv/full', '1000 CSV files'],
		['video/delta', 'Video, changed'],
		['csv/delta', 'CSV, changed']
	];
	let direction = $state('push');
	let which = $state('video/full');
	let sample = $state(0);

	// Chunks of a file by width; in the new version one was edited.
	const old = [9, 14, 7, 12, 10, 16, 8, 13, 11].map((w, id) => ({ w, id }));
	const edited = old.map((c) => (c.id === 3 ? { ...c, w: 18, fresh: true } : c));
</script>

<Seo
	title="dsync: fast file sync for Linux and Windows, over QUIC"
	description="Fast alternative to rsync for machines that are far apart: several connections at once, only the changes are sent. A command, a Rust crate and a C library."
	data={ABOUT}
/>

<main>
	<section class="wrap hero">
		<h1>Fast file sync for machines that are far apart</h1>
		<div class="start">
			<div>
				<p class="lead">
					dsync is used like rsync, but sends data over several QUIC connections at once. The next time,
					it sends only what changed.
				</p>
				<p class="links">
					<a class="main" href={doc('getting-started')}>Get started</a>
					<a href={resolve('/releases') + '/'}>All downloads</a>
				</p>
			</div>
			<Install />
		</div>

		<figure>
			<div class="controls">
				<div class="choice" role="group" aria-label="Direction">
					{#each DIRECTIONS as [id, label] (id)}
						<button aria-pressed={direction === id} onclick={() => (direction = id)}>{label}</button>
					{/each}
				</div>
				<div class="choice" role="group" aria-label="Data">
					{#each CASES as [id, label] (id)}
						<button aria-pressed={which === id} onclick={() => (which = id)}>{label}</button>
					{/each}
				</div>
			</div>
			<div class="bars"><Bars runs={data.bench[direction][which]} format={seconds} /></div>
			<figcaption>
				<span>
					Time between a Windows PC and a Linux server, 100 ms apart, one run each. Less is better.
					{#if direction === 'pull'}The server was busy with other work.{/if}
				</span>
				<a href={benchmarks}>All results, and how to run them yourself</a>
			</figcaption>
		</figure>
	</section>

	<section class="wrap ideas">
		<article>
			<svg viewBox="0 0 320 132" aria-hidden="true">
				{#each [0, 1, 2, 3] as lane (lane)}
					<path class="track" d="M0 {18 + lane * 32}H320" />
					{#each [0, 1, 2] as k (k)}
						<rect
							class={{ piece: true, pale: (lane + k) % 3 === 0 }}
							x={8 + ((lane * 47 + k * 104) % 262)}
							y={11 + lane * 32}
							width={(lane + k) % 2 ? 42 : 24}
							height="14"
							rx="3"
						/>
					{/each}
				{/each}
			</svg>
			<h3>Several connections</h3>
			<p>
				Over long distances one connection rarely fills the link. dsync opens four, and cuts large files
				into segments that travel side by side.
			</p>
		</article>
		<article>
			<div class="chunks" aria-hidden="true">
				<span>There already</span>
				<div>{#each old as c (c.id)}<i style:flex-grow={c.w}></i>{/each}</div>
				<span>Your version</span>
				<div>{#each edited as c (c.id)}<i class={{ fresh: c.fresh }} style:flex-grow={c.w}></i>{/each}</div>
			</div>
			<h3>Only the changes</h3>
			<p>
				Files are cut into chunks by their contents. Insert something in the middle, and only the chunk
				around it is sent, not everything after it.
			</p>
		</article>
		<article>
			<ol class="steps" aria-hidden="true">
				<li>Write to a temporary file</li>
				<li>Check its BLAKE3 hash</li>
				<li>Replace the old file</li>
			</ol>
			<h3>Never half a file</h3>
			<p>
				The old version stays until the new one is complete and verified. An interrupted transfer
				breaks nothing.
			</p>
		</article>
	</section>

	<section class="wrap use">
		<div>
			<h2>From the shell or from your program</h2>
			<p class="lead">
				One binary with no dependencies, a Rust crate, and a C library for everything else.
			</p>
		</div>
		<div class="code">
			<div class="choice" role="group" aria-label="Language">
				{#each data.samples as s, i (s.title)}
					<button aria-pressed={sample === i} onclick={() => (sample = i)}>{s.title}</button>
				{/each}
			</div>
			<!-- Our own samples, highlighted at build time. -->
			{@html data.samples[sample].html}
			<a href={doc(data.samples[sample].slug)}>{data.samples[sample].link}</a>
		</div>
	</section>

	<section class="wrap know">
		<h2>Good to know</h2>
		<dl>
			<div>
				<dt>Nothing to configure</dt>
				<dd>
					dsync starts its other half over SSH, so it has to be installed there too. If UDP is blocked, it
					goes through the SSH connection.
				</dd>
			</div>
			<div>
				<dt>Not always the fastest</dt>
				<dd>
					Where a network throttles UDP, <code>--transport ssh</code> can be quicker. For small changes
					rsync is about as good.
				</dd>
			</div>
			<div>
				<dt>More memory than rsync</dt>
				<dd>30 to 220 MB on each side for new data in our runs, against 20 to 70 MB.</dd>
			</div>
			<div>
				<dt>One way, contents first</dt>
				<dd>Owners, ACLs, extended attributes and hard links are not preserved.</dd>
			</div>
		</dl>
	</section>
</main>

<style>
	.hero {
		padding-top: clamp(40px, 6.5vw, 84px);
	}
	h1 {
		font-size: clamp(36px, 5.6vw, 60px);
		max-width: 15em;
	}
	.start {
		display: grid;
		grid-template-columns: repeat(2, minmax(0, 1fr));
		gap: 28px clamp(32px, 5vw, 64px);
		align-items: end;
		margin-top: 24px;
	}
	.links {
		display: flex;
		flex-wrap: wrap;
		align-items: center;
		gap: 8px 22px;
		margin-top: 22px;
		font-weight: 500;
	}
	.links a {
		display: inline-flex;
		align-items: center;
		min-height: 44px;
	}
	.main {
		padding: 0 20px;
		border-radius: 9px;
		background: light-dark(#1557ff, #2f69ff);
		color: #fff;
		text-decoration: none;
	}
	.main:hover {
		background: light-dark(#0c45d6, #1c57f0);
	}
	figure {
		margin: clamp(36px, 5vw, 56px) 0 0;
		padding: clamp(16px, 2.4vw, 28px);
		border: 1px solid var(--line);
		border-radius: 14px;
	}
	.controls {
		display: flex;
		flex-wrap: wrap;
		justify-content: space-between;
		gap: 10px;
	}
	.bars {
		/* Five or six rows: keep the page still when the choice changes. */
		min-height: 182px;
		margin-block: 24px;
	}
	figcaption {
		display: flex;
		flex-wrap: wrap;
		justify-content: space-between;
		gap: 4px 24px;
		color: var(--soft);
		font-size: 14px;
	}
	.ideas {
		display: grid;
		grid-template-columns: repeat(3, minmax(0, 1fr));
		gap: 48px clamp(28px, 4vw, 56px);
		margin-top: clamp(64px, 9vw, 120px);
	}
	.ideas h3 {
		margin: 22px 0 6px;
		font-size: 18px;
	}
	.ideas p,
	dd {
		color: var(--soft);
	}
	svg,
	.chunks,
	.steps {
		display: block;
		width: 100%;
		height: 132px;
	}
	.track {
		stroke: var(--line);
		stroke-width: 2;
	}
	.piece {
		fill: var(--accent);
	}
	.pale {
		fill: light-dark(#a9c2ff, #2b4788);
	}
	.chunks {
		display: flex;
		flex-direction: column;
		justify-content: center;
		gap: 6px;
		color: var(--soft);
		font-size: 14px;
	}
	.chunks div {
		display: flex;
		gap: 3px;
	}
	.chunks div + span {
		margin-top: 6px;
	}
	.chunks i {
		flex-basis: 0;
		height: 26px;
		border-radius: 3px;
		background: var(--rest);
	}
	.chunks .fresh {
		background: var(--accent);
	}
	.steps {
		display: grid;
		align-content: center;
		gap: 8px;
		margin: 0;
		padding: 0;
		list-style: none;
		font-size: 14px;
	}
	.steps li {
		padding: 6px 12px;
		border: 1px solid var(--line);
		border-radius: 7px;
	}
	.steps li:last-child {
		border-color: var(--accent);
		background: var(--accent);
		color: var(--bg);
		font-weight: 500;
	}
	.use {
		display: grid;
		grid-template-columns: minmax(0, 4fr) minmax(0, 7fr);
		gap: 32px clamp(32px, 5vw, 64px);
		margin-top: clamp(72px, 10vw, 136px);
	}
	.use .lead {
		margin-top: 14px;
	}
	.code :global(pre) {
		min-height: 252px;
		margin-block: 12px;
	}
	.code > a {
		font-weight: 500;
	}
	.know {
		margin-block: clamp(72px, 10vw, 136px) 96px;
	}
	dl {
		display: grid;
		grid-template-columns: repeat(2, minmax(0, 1fr));
		gap: 0 clamp(32px, 5vw, 64px);
		margin: 28px 0 0;
	}
	dl div {
		padding-block: 18px 24px;
		border-top: 1px solid var(--line);
	}
	dt {
		font-weight: 600;
	}
	dd {
		margin: 4px 0 0;
	}
	@media (max-width: 860px) {
		.start,
		.use,
		.ideas,
		dl {
			grid-template-columns: minmax(0, 1fr);
		}
		.ideas article {
			max-width: 480px;
		}
	}
</style>

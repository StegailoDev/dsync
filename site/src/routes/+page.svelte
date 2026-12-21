<script>
	import { resolve } from '$app/paths';
	import Race from '#lib/Race.svelte';
	import { RELEASES } from '#lib/site.js';

	let { data } = $props();
	const doc = (slug) => resolve('/docs/[slug]', { slug }) + '/';

	// Widths of the chunks of a file; in the new version one was edited.
	const old = [9, 14, 7, 12, 10, 16, 8, 13, 11].map((w, i) => ({ w, id: i }));
	const next = old.flatMap((c) => (c.id === 3 ? [{ w: 17, id: 'new', fresh: true }] : [c]));

	const RUST = `let mut cfg = Config::default();
cfg.options.delete = true;

let report = dsync::sync(
    "data/",
    "backup@host:/srv/data",
    &cfg,
)?;
let sent = report.receiver
    .files_transferred;`;
	const C = `dsync_config *cfg = dsync_config_new();
dsync_config_set(cfg, "delete", "true");

int status = dsync_sync(
    "data/",
    "backup@host:/srv/data",
    cfg, NULL);
if (status != DSYNC_OK)
    puts(dsync_last_error());`;
	const CLI = `# push, with progress
dsync -P ./data/ user@host:/srv/data

# pull
dsync user@host:/srv/logs/ ./logs

# what would a mirror change?
dsync -n --delete ./site/ host:/www`;
</script>

<svelte:head>
	<title>dsync: fast file sync over QUIC</title>
	<meta
		name="description"
		content="Copies files and directory trees to another machine over several QUIC connections and sends only what changed. A command, a Rust crate and a C library."
	/>
</svelte:head>

<section class="band hero">
	<div class="cols">
		<div class="intro">
			<h1>Copy files to another machine. Next time, send only what changed.</h1>
			<p>
				dsync is used like rsync, but spreads every transfer, even of a single file, over several
				connections at once. On long-distance links that can make it several times faster.
			</p>
			<pre><code>cargo install dsync-cli</code></pre>
			<p class="links">
				<a class="main" href={RELEASES}>Download</a>
				<a href={doc('getting-started')}>Get started</a>
			</p>
		</div>
		<Race bench={data.bench} />
	</div>
</section>

<section class="band">
	<div class="ideas">
		<article>
			<svg viewBox="0 0 320 150" role="img" aria-label="Four lanes carry pieces of a file between two machines">
				{#each [0, 1, 2, 3] as lane (lane)}
					<rect class="track" x="52" y={14 + lane * 33} width="216" height="22" />
					{#each [0, 1, 2] as k (k)}
						<rect
							class="piece"
							x={58 + ((lane * 29 + k * 68) % 172)}
							y={19 + lane * 33}
							width={k === lane % 3 ? 16 : 34}
							height="12"
						/>
					{/each}
				{/each}
				<rect class="box" x="0" y="8" width="44" height="134" />
				<rect class="box" x="276" y="8" width="44" height="134" />
			</svg>
			<h2>Several connections</h2>
			<p>
				Many networks limit every connection separately. dsync opens four, each with its own
				congestion control, and cuts large files into segments that travel side by side.
			</p>
		</article>
		<article>
			<div class="chunks" role="img" aria-label="Two versions of a file cut into chunks; only the changed chunk is sent">
				<span>at the destination</span>
				<div class="row">
					{#each old as c (c.id)}<i style:flex-grow={c.w}></i>{/each}
				</div>
				<span>your new version</span>
				<div class="row">
					{#each next as c (c.id)}<i class={{ fresh: c.fresh }} style:flex-grow={c.w}></i>{/each}
				</div>
			</div>
			<h2>Only the changes</h2>
			<p>
				Files are cut where their contents say so, not every so many bytes. Insert something and the
				rest merely moves: only the chunk around the edit is sent.
			</p>
		</article>
		<article>
			<ol class="steps">
				<li>receive into a temporary file</li>
				<li>check the BLAKE3 hash</li>
				<li>set times and permissions</li>
				<li>replace the old file</li>
			</ol>
			<h2>Never half a file</h2>
			<p>
				The old version stays in place until the new one is complete and verified. An interrupted
				transfer leaves nothing broken behind.
			</p>
		</article>
	</div>
</section>

<section class="band use">
	<h2>A command, a Rust crate, a C library</h2>
	<div class="ways">
		<article>
			<h3>Command</h3>
			<pre><code>{CLI}</code></pre>
			<a href={doc('cli')}>All options</a>
		</article>
		<article>
			<h3>Rust</h3>
			<pre><code>{RUST}</code></pre>
			<a href={doc('rust')}>Using the crate</a>
		</article>
		<article>
			<h3>C, and what can call it</h3>
			<pre><code>{C}</code></pre>
			<a href={doc('c')}>Using the C library</a>
		</article>
	</div>
</section>

<section class="band know">
	<div class="facts">
		<h2>Good to know</h2>
		<dl>
			<dt>Nothing to set up</dt>
			<dd>
				It starts its other half over SSH, so dsync must be installed there too. If UDP is blocked,
				it goes through the SSH connection.
			</dd>
			<dt>Not always the fastest</dt>
			<dd>
				Where a network throttles UDP, <code>--transport ssh</code> can be quicker, and for small
				changes rsync is about as good. <a href={doc('benchmarks')}>All measurements</a>
			</dd>
			<dt>More memory than rsync</dt>
			<dd>Between 30 and 220 MB on each side in our runs of new data, against 20 to 70 MB.</dd>
			<dt>One way, contents first</dt>
			<dd>Owners, ACLs, extended attributes and hard links are not preserved.</dd>
		</dl>
	</div>
</section>

<style>
	.hero {
		background: var(--field);
		color: var(--on-field);
		padding-top: clamp(24px, 4vw, 56px);
	}
	.cols {
		display: grid;
		grid-template-columns: minmax(0, 5fr) minmax(0, 6fr);
		gap: 40px clamp(32px, 5vw, 80px);
		align-items: center;
	}
	h1 {
		font-size: clamp(33px, 4.2vw, 52px);
		line-height: 1.04;
	}
	.intro p {
		margin-top: 20px;
		font-size: 19px;
		max-width: 34em;
	}
	.intro pre {
		margin-top: 24px;
		background: var(--on-field);
		color: #f4f1e4;
	}
	.links {
		display: flex;
		flex-wrap: wrap;
		gap: 12px 24px;
		align-items: center;
	}
	.links a {
		color: inherit;
		font-weight: 650;
		display: inline-flex;
		align-items: center;
		min-height: 48px;
	}
	.links a:focus-visible {
		outline-color: var(--on-field);
	}
	.main {
		border: 2px solid var(--on-field);
		padding: 0 22px;
		text-decoration: none;
	}
	.main:hover {
		background: var(--on-field);
		color: var(--field);
	}
	.ideas,
	.ways {
		display: grid;
		grid-template-columns: repeat(3, minmax(0, 1fr));
		gap: 48px clamp(28px, 4vw, 56px);
	}
	.ideas h2 {
		font-size: 25px;
		margin: 24px 0 10px;
	}
	.ideas p {
		color: var(--soft);
	}
	svg,
	.chunks,
	.steps {
		display: block;
		width: 100%;
		height: 170px;
	}
	.track {
		fill: var(--panel);
	}
	.piece {
		fill: var(--field);
	}
	.box {
		fill: var(--ink);
	}
	.chunks {
		display: flex;
		flex-direction: column;
		justify-content: center;
		gap: 6px;
		font-size: 15px;
		color: var(--soft);
	}
	.row {
		display: flex;
		gap: 3px;
		height: 40px;
	}
	.row + span {
		margin-top: 8px;
	}
	.row i {
		flex-basis: 0;
		background: var(--ink);
	}
	.row .fresh {
		background: var(--field);
		outline: 2px solid var(--ink);
		outline-offset: -2px;
	}
	.steps {
		margin: 0;
		padding: 0;
		list-style: none;
		display: grid;
		gap: 4px;
	}
	.steps li {
		display: flex;
		align-items: center;
		padding: 0 14px;
		background: var(--panel);
		font-size: 16px;
	}
	.steps li:last-child {
		background: var(--field);
		color: var(--on-field);
		font-weight: 650;
	}
	.use {
		border-top: 1px solid var(--line);
	}
	.use h2 {
		margin-bottom: 32px;
	}
	.ways h3 {
		font-size: 20px;
		margin-bottom: 12px;
	}
	.ways article {
		display: flex;
		flex-direction: column;
	}
	.ways pre {
		flex: 1;
		font-size: 13px;
	}
	.ways a {
		display: inline-flex;
		align-items: center;
		min-height: 44px;
		margin-top: 6px;
		font-weight: 550;
	}
	.know {
		background: var(--panel);
	}
	.facts {
		display: grid;
		grid-template-columns: minmax(0, 1fr) minmax(0, 2.4fr);
		gap: 24px 48px;
	}
	dl {
		margin: 0;
		display: grid;
		grid-template-columns: minmax(0, 1fr) minmax(0, 2fr);
		gap: 18px 32px;
	}
	dt {
		font-weight: 700;
	}
	dd {
		margin: 0;
		max-width: 36em;
	}
	@media (max-width: 960px) {
		.cols,
		.ideas,
		.ways,
		.facts {
			grid-template-columns: minmax(0, 1fr);
		}
	}
	@media (max-width: 600px) {
		dl {
			grid-template-columns: minmax(0, 1fr);
			gap: 4px;
		}
		dd {
			margin-bottom: 14px;
		}
	}
</style>

<script>
	import { resolve } from '$app/paths';
	import Bars from '#lib/Bars.svelte';
	import Seo from '#lib/Seo.svelte';
	import { REPO, megabytes, seconds } from '#lib/site.js';

	let { data } = $props();

	const METRICS = [
		['time', 'Time', seconds],
		['clientMemory', 'Client memory', megabytes],
		['serverMemory', 'Server memory', megabytes],
		['cpu', 'CPU time', seconds],
		['wire', 'On the wire', megabytes]
	];
	const CASES = [
		['video/full', 'Video, new', 'One 1 GiB file that does not compress'],
		['csv/full', 'CSV, new', '1000 files, 1 GiB, in nested directories'],
		['video/delta', 'Video, changed', 'The other side has a slightly older version'],
		['csv/delta', 'CSV, changed', '120 of the 1000 files are slightly older']
	];
	const DIRECTIONS = [
		['push', 'Upload'],
		['pull', 'Download']
	];
	const PLACES = [
		[
			'server',
			'To another machine',
			'Between a Windows PC and a small Linux server, about 100 ms apart over the internet.'
		],
		['s3', 'S3', 'Between a PC and a bucket of an S3-compatible storage, over a line of 1 Gbit/s.']
	];
	const NOISE = [
		['push', 'noise/full', 'Upload, new'],
		['pull', 'noise/full', 'Download, new'],
		['push', 'noise/delta', 'Upload, over another version'],
		['pull', 'noise/delta', 'Download, over another version']
	];
	let metric = $state('time');
	const format = $derived(METRICS.find(([id]) => id === metric)[2]);
</script>

<Seo
	title="Benchmarks: dsync, rsync, AWS CLI, rclone, mutagen and curl"
	description="dsync compared with rsync, rclone and mutagen over the internet, with the AWS CLI and s5cmd for S3, and with curl, wget and aria2 for downloads."
/>

<main class="wrap">
	<header>
		<h1>Benchmarks</h1>
		<p class="lead">
			dsync against rsync, rclone and mutagen between two machines, against the AWS CLI, s5cmd and rclone
			for S3, and against curl, wget and aria2 for a download. Every bar is the median of three runs.
		</p>
		<nav aria-label="On this page">
			<a href="#server">Another machine</a>
			<a href="#s3">S3</a>
			<a href="#link">Downloads</a>
			<a href="#versions">dsync versions</a>
			<a href="#run-it-yourself">Run it yourself</a>
			<a href="#raw">Raw results</a>
			<a href="{REPO}/tree/master/bench">Source code</a>
		</nav>
	</header>

	<div class="metric">
		<div class="choice" role="group" aria-label="Measure">
			{#each METRICS as [id, label] (id)}
				<button aria-pressed={metric === id} onclick={() => (metric = id)}>{label}</button>
			{/each}
		</div>
		<span>Less is better.</span>
	</div>

	{#snippet chart(runs, name, what, ordered)}
		<figure>
			<figcaption><h4>{name}</h4>{what}</figcaption>
			{#if runs[0]?.[metric] === undefined}
				<p class="unknown">Not measured: this server is not ours.</p>
			{:else}
				<Bars {runs} value={metric} {format} {ordered} />
			{/if}
		</figure>
	{/snippet}

	{#each PLACES as [place, title, note] (place)}
		<section aria-labelledby={place}>
			<h2 id={place}>{title}</h2>
			<p class="note">{note} Measured with {data.measured[place]}.</p>
			{#each DIRECTIONS as [direction, name] (direction)}
				<h3>{name}</h3>
				<div class="charts">
					{#each CASES as [id, what, about] (id)}
						{@render chart(data.bench[place][direction][id], what, about)}
					{/each}
				</div>
			{/each}
			{#if place === 's3' && data.bench.s3.push['noise/full'].length}
				<h3>Stress test: pure noise</h3>
				<p class="note">
					One file of 1 GiB of random bytes, and another version that has nothing in common with it.
					Nothing can be compressed or reused, so all the work that dsync does to save time is in vain.
				</p>
				<div class="charts">
					{#each NOISE as [direction, id, what] (what)}
						{@render chart(data.bench.s3[direction][id], what, '')}
					{/each}
				</div>
			{/if}
		</section>
	{/each}

	<section aria-labelledby="link">
		<h2 id="link">Downloads</h2>
		<p class="note">One file of 1 GiB from an HTTPS link, over the same line of 1 Gbit/s. Measured with
			{data.measured.s3}.</p>
		<div class="charts">
			{@render chart(data.bench.link, 'Video', 'One file that does not compress')}
		</div>
	</section>

	<section aria-labelledby="versions">
		<h2 id="versions">dsync versions</h2>
		<p class="note">
			The same runs with S3, with earlier versions of dsync. 1 GiB takes at least 9 seconds over this
			line, so new data cannot get much faster. The memory changed more: uploads of new data need less
			than half of what 0.3.0 took, but a new video needs more on download. The versions were measured
			on 27 and 28 December 2026, not side by side, so a few tenths of a second mean nothing.
		</p>
		{#each DIRECTIONS as [direction, name] (direction)}
			<h3>{name}</h3>
			<div class="charts">
				{#each CASES as [id, what, about] (id)}
					{@render chart(data.bench.versions[direction][id], what, about, true)}
				{/each}
			</div>
		{/each}
	</section>

	<div class="prose text">
		<!-- Sections of docs/benchmarks.md, rendered at build time. -->
		{@html data.text['What to make of it']}
		{@html data.text['Method']}
		{@html data.text['Run it yourself']}
		<h2 id="raw">Raw results</h2>
		<p>One JSON object per run, with everything that was recorded:</p>
		<ul>
			{#each data.files as f (f.name)}
				<li><a href={resolve('/bench/[file]', { file: f.name })} download>{f.name}</a>, {f.runs} runs</li>
			{/each}
		</ul>
	</div>
</main>

<style>
	main {
		padding-block: clamp(36px, 6vw, 72px) 96px;
	}
	.lead {
		max-width: 44em;
		margin-top: 20px;
	}
	nav {
		display: flex;
		flex-wrap: wrap;
		gap: 4px 24px;
		margin-top: 18px;
		font-weight: 500;
	}
	nav a {
		display: inline-flex;
		align-items: center;
		min-height: 40px;
	}
	.metric {
		position: sticky;
		top: 60px;
		z-index: 1;
		display: flex;
		flex-wrap: wrap;
		align-items: center;
		gap: 8px 16px;
		margin-top: 36px;
		padding-block: 12px;
		background: var(--bg);
		color: var(--soft);
		font-size: 14px;
	}
	section {
		margin-top: 32px;
	}
	section + section {
		margin-top: 72px;
	}
	.note {
		margin-top: 8px;
		max-width: 46em;
		color: var(--soft);
	}
	.charts {
		display: grid;
		grid-template-columns: repeat(2, minmax(0, 1fr));
		gap: 44px clamp(32px, 6vw, 72px);
		margin-top: 24px;
	}
	figure {
		margin: 0;
	}
	figcaption {
		margin-bottom: 16px;
		padding-top: 14px;
		border-top: 1px solid var(--line);
		color: var(--soft);
		font-size: 15px;
	}
	section > h2 {
		/* The page's header and the choice of what is shown stay on top. */
		scroll-margin-top: 140px;
	}
	section > h3 {
		margin-top: 48px;
		font-size: 21px;
	}
	h4 {
		margin: 0;
		color: var(--ink);
		font-size: 17px;
		font-weight: 600;
		line-height: 1.35;
	}
	.unknown {
		color: var(--soft);
		font-size: 15px;
	}
	.text {
		max-width: 760px;
		margin-top: 80px;
	}
	@media (max-width: 800px) {
		.charts {
			grid-template-columns: minmax(0, 1fr);
		}
		.metric {
			position: static;
		}
	}
</style>

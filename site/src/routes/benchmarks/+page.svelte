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
		['video/full', 'Video, new', 'One 5 GiB file that does not compress'],
		['csv/full', 'CSV, new', '1000 files, 5 GiB, in nested directories'],
		['video/delta', 'Video, changed', 'The other side has a slightly older version'],
		['csv/delta', 'CSV, changed', '120 of the 1000 files are slightly older']
	];
	const DIRECTIONS = [
		['push', 'Upload', 'From the PC to the server, which had nothing else to do.'],
		[
			'pull',
			'Download',
			'From the server to the PC. The server had other work to do, so compare these with each other, not with the uploads. dsync over SSH was not run with the video here.'
		]
	];
	let metric = $state('time');
	const format = $derived(METRICS.find(([id]) => id === metric)[2]);
</script>

<Seo
	title="Benchmarks: dsync, rsync, rclone and mutagen compared"
	description="dsync compared with rsync, rclone and mutagen over the internet: time, memory, CPU and traffic, with raw results and scripts to run it yourself."
/>

<main class="wrap">
	<header>
		<h1>Benchmarks</h1>
		<p class="lead">
			dsync against rsync, rclone and mutagen between a Windows PC and a small Linux server, about 100 ms
			apart over the internet. It is well ahead when much new data has to move. For small changes rsync
			is as good, and two of the downloads were faster with other tools.
		</p>
		<nav aria-label="On this page">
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

	{#each DIRECTIONS as [direction, title, note] (direction)}
		<section aria-labelledby={direction}>
			<h2 id={direction}>{title}</h2>
			<p class="note">{note}</p>
			<div class="charts">
				{#each CASES as [id, name, what] (id)}
					<figure>
						<figcaption><h3>{name}</h3>{what}</figcaption>
						<Bars runs={data.bench[direction][id]} value={metric} {format} />
					</figure>
				{/each}
			</div>
		</section>
	{/each}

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
		<p>
			The first file also holds eight dsync downloads from the idle server, measured before that series was
			stopped. They are not in the charts.
		</p>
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
		margin-top: 28px;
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
	figcaption h3 {
		color: var(--ink);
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

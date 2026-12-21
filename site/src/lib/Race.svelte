<script>
	import { onDestroy } from 'svelte';

	let { bench } = $props();
	const SPEED = 60;
	const directions = [
		['push', 'Upload'],
		['pull', 'Download']
	];
	const cases = [
		['video/full', 'One 5 GiB video'],
		['csv/full', '1000 CSV files'],
		['video/delta', 'Video, changed'],
		['csv/delta', 'CSVs, changed']
	];
	let direction = $state('push');
	let which = $state('video/full');
	// Seconds into a replay; null shows the final result.
	let clock = $state(null);
	let frame;

	const rows = $derived(bench[direction][which]);
	const longest = $derived(Math.max(...rows.map((r) => r.seconds)));
	const time = (s) => (s < 10 ? s.toFixed(1) : Math.round(s)) + ' s';

	function stop() {
		if (frame) cancelAnimationFrame(frame);
		frame = undefined;
		clock = null;
	}
	function replay() {
		stop();
		// Short races would be over at once at 60 times the speed.
		const speed = Math.min(SPEED, longest / 3);
		const start = performance.now();
		const tick = (now) => {
			clock = ((now - start) / 1000) * speed;
			if (clock >= longest) stop();
			else frame = requestAnimationFrame(tick);
		};
		frame = requestAnimationFrame(tick);
	}
	function choose(set) {
		stop();
		set();
	}
	onDestroy(() => {
		if (frame) cancelAnimationFrame(frame);
	});
</script>

<figure>
	<div class="controls">
		<div role="group" aria-label="Direction">
			{#each directions as [id, label] (id)}
				<button aria-pressed={direction === id} onclick={() => choose(() => (direction = id))}>{label}</button>
			{/each}
		</div>
		<div role="group" aria-label="Data">
			{#each cases as [id, label] (id)}
				<button aria-pressed={which === id} onclick={() => choose(() => (which = id))}>{label}</button>
			{/each}
		</div>
	</div>
	<ol>
		{#each rows as r (r.label)}
			<li class={{ ours: r.ours }}>
				<span class="name">{r.label}</span>
				<span class="lane">
					<span class="bar" style:width="{(Math.min(clock ?? r.seconds, r.seconds) / longest) * 100}%"></span>
				</span>
				<span class="time">{clock === null || clock >= r.seconds ? time(r.seconds) : ''}</span>
			</li>
		{/each}
	</ol>
	<figcaption>
		<button class="replay" onclick={replay}>Replay the race</button>
		<span>Windows PC and a Linux server, over the internet. Shorter is better.</span>
	</figcaption>
</figure>

<style>
	figure {
		margin: 0;
	}
	.controls {
		display: flex;
		flex-wrap: wrap;
		gap: 8px 20px;
	}
	.controls div {
		display: flex;
		flex-wrap: wrap;
		gap: 4px;
	}
	button {
		font: inherit;
		font-size: 15px;
		font-weight: 550;
		min-height: 44px;
		padding: 0 13px;
		border: 2px solid transparent;
		background: none;
		color: inherit;
		cursor: pointer;
	}
	button:hover {
		border-color: currentColor;
	}
	button[aria-pressed='true'] {
		background: var(--on-field);
		color: var(--field);
	}
	button:focus-visible {
		outline-color: var(--on-field);
	}
	ol {
		list-style: none;
		margin: 18px 0;
		padding: 0;
		/* Six rows at most, so the page does not jump between cases. */
		min-height: calc(6 * 44px);
	}
	li {
		display: grid;
		grid-template-columns: 9.6em minmax(0, 1fr) 3.6em;
		align-items: center;
		gap: 12px;
		height: 44px;
		font-size: 16px;
	}
	.ours {
		font-weight: 750;
	}
	.lane {
		height: 26px;
		background: rgb(21 20 15 / 0.08);
	}
	.bar {
		display: block;
		height: 100%;
		min-width: 3px;
		background: rgb(21 20 15 / 0.38);
	}
	.ours .bar {
		background: var(--on-field);
	}
	.time {
		text-align: right;
		font-variant-numeric: tabular-nums;
		white-space: nowrap;
	}
	figcaption {
		display: flex;
		flex-wrap: wrap;
		align-items: center;
		gap: 8px 16px;
		font-size: 15px;
	}
	.replay {
		border-color: currentColor;
	}
	.replay:hover {
		background: var(--on-field);
		color: var(--field);
	}
	@media (max-width: 520px) {
		li {
			grid-template-columns: minmax(0, 1fr) auto;
			gap: 0 8px;
			height: 54px;
			align-content: center;
		}
		ol {
			min-height: calc(6 * 54px);
		}
		.lane {
			grid-row: 2;
			grid-column: 1 / -1;
			height: 18px;
		}
	}
	@media (prefers-reduced-motion: reduce) {
		.replay {
			display: none;
		}
	}
</style>

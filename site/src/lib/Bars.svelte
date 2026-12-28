<script>
	// One bar per tool, the best first unless `ordered` says to keep the order.
	let { runs, value = 'time', format, ordered = false } = $props();
	const rows = $derived(ordered ? runs : [...runs].sort((a, b) => a[value] - b[value]));
	const longest = $derived(Math.max(...rows.map((r) => r[value])));
</script>

<ol>
	{#each rows as r (r.label)}
		<li class={{ ours: r.ours }}>
			<span class="name">{r.label}</span>
			<span class="lane"><span class="bar" style:width="{(r[value] / longest) * 100}%"></span></span>
			<span class="value">{format(r[value])}</span>
		</li>
	{/each}
</ol>

<style>
	ol {
		list-style: none;
		margin: 0;
		padding: 0;
		display: grid;
		gap: 10px;
	}
	li {
		display: grid;
		grid-template-columns: 8.2em minmax(0, 1fr) 4.6em;
		align-items: center;
		gap: 12px;
		font-size: 15px;
		line-height: 1.4;
	}
	.name {
		color: var(--soft);
		white-space: nowrap;
	}
	.ours :is(.name, .value) {
		color: var(--ink);
		font-weight: 600;
	}
	.bar {
		display: block;
		height: 18px;
		min-width: 3px;
		border-radius: 3px;
		background: var(--rest);
		transition: width 0.35s cubic-bezier(0.2, 0.7, 0.2, 1);
	}
	.ours .bar {
		background: var(--accent);
	}
	.value {
		text-align: right;
		font-variant-numeric: tabular-nums;
		white-space: nowrap;
	}
	@media (max-width: 480px) {
		li {
			grid-template-columns: 7.8em minmax(0, 1fr) 4.2em;
			gap: 8px;
			font-size: 14px;
		}
	}
	@media (prefers-reduced-motion: reduce) {
		.bar {
			transition: none;
		}
	}
</style>

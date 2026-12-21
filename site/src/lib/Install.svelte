<script>
	import { INSTALL } from '#lib/site.js';

	let system = $state('Linux');
	let copied = $state(false);

	$effect(() => {
		if (/Windows/.test(navigator.userAgent)) system = 'Windows';
	});

	async function copy() {
		await navigator.clipboard.writeText(INSTALL[system]);
		copied = true;
		setTimeout(() => (copied = false), 1500);
	}
</script>

<div class="install">
	<div class="tabs" role="group" aria-label="System">
		{#each Object.keys(INSTALL) as name (name)}
			<button aria-pressed={system === name} onclick={() => (system = name)}>{name}</button>
		{/each}
	</div>
	<div class="command">
		<pre><code>{INSTALL[system]}</code></pre>
		<button onclick={copy} aria-live="polite">{copied ? 'Copied' : 'Copy'}</button>
	</div>
</div>

<style>
	.install {
		margin-top: 24px;
	}
	button {
		font: inherit;
		font-size: 15px;
		font-weight: 600;
		min-height: 44px;
		padding: 0 16px;
		border: 0;
		background: none;
		color: inherit;
		cursor: pointer;
	}
	.tabs button[aria-pressed='true'],
	.command {
		background: light-dark(#15140f, #2b2920);
		color: #f4f1e4;
	}
	.command {
		display: flex;
		align-items: center;
	}
	pre {
		flex: 1;
		background: none;
		font-size: clamp(12px, 3.3vw, 14.5px);
		padding-right: 0;
		white-space: pre-wrap;
	}
	pre code {
		overflow-wrap: anywhere;
	}
	.command button {
		color: var(--field);
	}
	button:focus-visible {
		outline-offset: -3px;
		outline-color: currentColor;
	}
</style>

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

<div>
	<div class="choice" role="group" aria-label="System">
		{#each Object.keys(INSTALL) as name (name)}
			<button aria-pressed={system === name} onclick={() => (system = name)}>{name}</button>
		{/each}
	</div>
	<div class="command">
		<code>{INSTALL[system]}</code>
		<button onclick={copy} aria-live="polite">{copied ? 'Copied' : 'Copy'}</button>
	</div>
</div>

<style>
	.command {
		display: flex;
		align-items: center;
		gap: 8px;
		margin-top: 10px;
		padding: 5px 5px 5px 16px;
		border: 1px solid var(--line);
		border-radius: var(--radius);
		background: var(--raised);
	}
	code {
		flex: 1;
		font-size: 14px;
		line-height: 1.5;
		padding-block: 8px;
	}
	.command button {
		min-height: 40px;
		padding: 0 14px;
		border: 1px solid var(--line);
		border-radius: 7px;
		background: var(--bg);
		font-size: 14px;
		font-weight: 500;
	}
	.command button:hover {
		border-color: var(--rest);
	}
	@media (max-width: 480px) {
		.command {
			flex-direction: column;
			align-items: stretch;
			padding: 6px;
		}
		code {
			padding: 8px 8px 4px;
			font-size: 13px;
		}
		.command button {
			min-height: 44px;
		}
	}
</style>

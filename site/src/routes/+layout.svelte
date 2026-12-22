<script>
	import '../app.css';
	import { page } from '$app/state';
	import { resolve } from '$app/paths';
	import { REPO } from '#lib/site.js';

	let { children } = $props();
	const LINKS = [
		['/docs', 'Docs', resolve('/docs/[slug]', { slug: 'getting-started' }) + '/'],
		['/benchmarks', 'Benchmarks', resolve('/benchmarks') + '/'],
		['/releases', 'Releases', resolve('/releases') + '/']
	];
</script>

<header>
	<div class="wrap">
		<a class="logo" href={resolve('/')}>
			<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M2 6h13M20 6h2M2 12h5M12 12h10M2 18h17" /></svg>
			dsync
		</a>
		<nav aria-label="Main">
			{#each LINKS as [path, label, href] (path)}
				<a {href} aria-current={page.url.pathname.startsWith(path) ? 'true' : undefined}>{label}</a>
			{/each}
			<a class="repo" href={REPO}>GitHub</a>
		</nav>
	</div>
</header>

{@render children()}

<footer>
	<div class="wrap">
		<p>Free software under the MIT license.</p>
		<nav aria-label="Footer">
			<a href={REPO}>Source code</a>
			<a href="https://crates.io/crates/dsync-core">crates.io</a>
			<a href="https://docs.rs/dsync-core">docs.rs</a>
			<a href="{REPO}/issues">Report a problem</a>
		</nav>
	</div>
</footer>

<style>
	header {
		position: sticky;
		top: 0;
		z-index: 2;
		background: var(--bg);
		border-bottom: 1px solid var(--line);
	}
	.wrap {
		display: flex;
		flex-wrap: wrap;
		align-items: center;
		justify-content: space-between;
		gap: 0 20px;
	}
	header .wrap {
		min-height: 60px;
	}
	.logo {
		display: inline-flex;
		align-items: center;
		gap: 9px;
		min-height: 44px;
		color: inherit;
		font-size: 19px;
		font-weight: 650;
		letter-spacing: -0.03em;
		text-decoration: none;
	}
	svg {
		width: 22px;
		stroke: var(--accent);
		stroke-width: 3;
		stroke-linecap: round;
	}
	nav {
		display: flex;
		flex-wrap: wrap;
		gap: 0 clamp(14px, 2.4vw, 28px);
		font-size: 15px;
	}
	nav a {
		display: inline-flex;
		align-items: center;
		min-height: 44px;
		color: var(--soft);
		text-decoration: none;
	}
	nav a:hover,
	nav a[aria-current] {
		color: var(--ink);
	}
	footer {
		border-top: 1px solid var(--line);
		padding-block: 28px;
		color: var(--soft);
		font-size: 15px;
	}
	@media (max-width: 480px) {
		/* The footer has the same link. */
		header .repo {
			display: none;
		}
		header .wrap {
			gap: 0 10px;
		}
		header nav {
			font-size: 14px;
			gap: 0 14px;
		}
		.logo {
			font-size: 17px;
			gap: 6px;
		}
		header svg {
			width: 18px;
		}
	}
</style>

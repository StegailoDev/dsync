import { redirect } from '@sveltejs/kit';
import { resolve } from '$app/paths';

// Where the page used to be.
export const load = () => redirect(308, resolve('/benchmarks') + '/');

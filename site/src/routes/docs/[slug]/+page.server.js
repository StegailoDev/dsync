import { error } from '@sveltejs/kit';
import { menu, render, slugs } from '#lib/docs.server.js';

export const entries = () => slugs.map((slug) => ({ slug }));

export const load = ({ params }) => {
	if (!slugs.includes(params.slug)) error(404, 'No such page');
	return { menu, page: render(params.slug) };
};

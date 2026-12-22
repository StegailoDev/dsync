export const REPO = 'https://github.com/StegailoDev/dsync';
export const RELEASES = `${REPO}/releases`;
export const AUTHOR = { name: 'StegailoDev', url: 'https://github.com/StegailoDev' };
export const SITE = 'https://dsync.stegailo.com';
export const INSTALL = {
	Linux: `curl -fsSL ${SITE}/install.sh | sh`,
	Windows: `irm ${SITE}/install.ps1 | iex`
};

/** A number with as many digits as it deserves. */
const digits = (n) => (n < 10 ? n.toFixed(1) : Math.round(n).toString());
export const seconds = (n) => `${digits(n)} s`;
export const megabytes = (n) => (n >= 1000 ? `${(n / 1000).toFixed(2)} GB` : `${digits(n)} MB`);

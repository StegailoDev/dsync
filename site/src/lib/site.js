export const REPO = 'https://github.com/StegailoDev/dsync';
export const RELEASES = `${REPO}/releases`;
export const SITE = 'https://dsync.stegailo.com';
export const INSTALL = {
	Linux: `curl -fsSL ${SITE}/install.sh | sh`,
	Windows: `irm ${SITE}/install.ps1 | iex`
};

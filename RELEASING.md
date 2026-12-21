# Releasing

Pushing a tag `vX.Y.Z` builds the binaries and the C libraries, creates the
GitHub release and publishes the crates.

## Every release

1. Set the new version in `Cargo.toml`, in both places:
   `[workspace.package] version` and the `dsync-core` entry of
   `[workspace.dependencies]`. Run `cargo check` to update `Cargo.lock`.
2. Add a `## X.Y.Z` section to `CHANGELOG.md`. It becomes the release notes.
3. Commit, push, and wait for CI to pass.
4. Tag and push:

   ```sh
   git tag vX.Y.Z
   git push origin vX.Y.Z
   ```

The workflow stops before publishing anything if the tag does not match the
version, the changelog has no such section, or a test or build fails. To try
the builds without a release, start the *Release* workflow by hand: it stops
after building.

A version on crates.io can be yanked but never replaced. If something is wrong
with a release, publish a new patch version.

## Once, for a new repository

* **Secret `CARGO_REGISTRY_TOKEN`** (Settings → Secrets and variables →
  Actions): a crates.io API token allowed to publish new crates and updates.
  Without it the release is made but the crates are not published.
* **Secrets `CLOUDFLARE_API_TOKEN` and `CLOUDFLARE_ACCOUNT_ID`**: the account
  that holds `stegailo.com`, and a token with the permission *Account →
  Cloudflare Pages → Edit*. The *Website* workflow creates the Pages project
  `dsync` and deploys to it on every change of the site or the documentation.
  Without them it only builds.
* **Domain**: after the first deployment, in the Cloudflare dashboard, Pages →
  `dsync` → Custom domains → add `dsync.stegailo.com`.

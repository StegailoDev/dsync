# Releasing

Pushing a tag `vX.Y.Z` builds the binaries and the C libraries, runs the
tests, creates the GitHub release with its checksums, publishes the crates and
updates the website. Nothing runs on ordinary pushes.

## Every release

1. Set the new version in `Cargo.toml`, in both places:
   `[workspace.package] version` and the `dsync-core` entry of
   `[workspace.dependencies]`. Run `cargo check` to update `Cargo.lock`.
2. Add a `## X.Y.Z` section to `CHANGELOG.md`. It becomes the release notes.
3. Commit, push, and start the *Release* workflow on `master` by hand. It runs
   the tests and builds everything without publishing. It also fills the build
   cache, which makes the real release faster.
4. Tag and push:

   ```sh
   git tag vX.Y.Z
   git push origin vX.Y.Z
   ```

The workflow stops before publishing anything if the tag does not match the
version, the changelog has no such section, or a test or build fails.

A version on crates.io can be yanked but never replaced. If something is wrong
with a release, publish a new patch version.

## Once, for a new repository

* **Secret `CARGO_REGISTRY_TOKEN`** (Settings → Secrets and variables →
  Actions): a crates.io API token allowed to publish new crates and updates.
  Without it the release is made but the crates are not published.
* **Secrets `CLOUDFLARE_API_TOKEN` and `CLOUDFLARE_ACCOUNT_ID`**: the account
  that holds `stegailo.com`, and a token with the permission *Account →
  Cloudflare Pages → Edit*. The *Website* workflow creates the Pages project
  `dsync` if needed and deploys to it, after a release or when started by hand.
  Without them it only builds.
* **Domain**: after the first deployment, in the Cloudflare dashboard, Pages →
  `dsync` → Custom domains → add `dsync.stegailo.com`.

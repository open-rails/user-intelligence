# Releasing

## Branches

Feature branch → open RC → master → tag, as in every open-rails repository.

- [OPEN.md](OPEN.md) names the one open RC, `rc/X.Y.Z`, cut from master for the version it becomes. Branch from it and target it, never master.
- master takes pull requests only from this repository's `rc/*` and `release/*` branches; the `Source branch` check refuses any other head.
- A consumer works against the RC through a local `go.work`, and its own RC pins the RC's commit (a pseudo-version: `go get github.com/open-rails/user-intelligence@rc/X.Y.Z`). The RC is released once, as `vX.Y.Z`, when it merges to master; consumers then pin that tag. Changes are never tagged one by one.

## Tags

A release is a `vX.Y.Z` tag on master. It versions the Go module, and `.github/workflows/release.yaml` publishes `@openrails/user-intelligence-ui` (`sdk/ui`) to npm as `X.Y.Z`. The workflow typechecks, lints and builds the package, sets its version from the tag (`package.json` stays `0.0.0` in git), checks that the packed tarball holds every `exports` target, and publishes it with npm trusted publishing and provenance. No npm token is stored.

- A prerelease (`v0.5.0-rc.1`) goes to the `next` dist-tag, a version older than `latest` to `release-X.Y`, any other to `latest`. A version already on npm is skipped.
- Retry a tag with `gh workflow run release.yaml --ref vX.Y.Z -f tag=vX.Y.Z`. Provenance names the run's commit, so a tag dispatched from another ref publishes without it.

## First publish

npm trusts a workflow only for a package that already exists, so a maintainer of the `@openrails` npm scope publishes 0.4.0 by hand, once:

```sh
git clone https://github.com/open-rails/user-intelligence.git
cd user-intelligence
git checkout v0.4.0
cd sdk/ui
npm login
pnpm install --frozen-lockfile --ignore-scripts
pnpm build
npm pkg set version=0.4.0
npm publish --access public --provenance=false
```

`--provenance=false` overrides the package's `publishConfig`, since provenance can only be generated in CI.

Then, in the package's settings on npmjs.com, add a Trusted Publisher: GitHub Actions, organization `open-rails`, repository `user-intelligence`, workflow filename `release.yaml`, no environment. With npm 11.16 or later the same is `npm trust github @openrails/user-intelligence-ui --repo open-rails/user-intelligence --file release.yaml --allow-publish`. Afterwards, Publishing access → "Require two-factor authentication and disallow tokens" leaves the workflow as the only publisher.

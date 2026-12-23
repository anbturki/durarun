# Contributing

## Issues

Open an issue to report a bug or propose a change. Describe what you did, what you expected and what happened. Report vulnerabilities as described in [SECURITY.md](SECURITY.md), not as issues.

## Pull requests

1. Fork the repository and create a branch.
2. Keep the change small and focused on one thing.
3. Make sure the repository's checks pass.
4. Open a pull request that says what changed and why.

After a change to the Go modules, run `sh scripts/licenses.sh`.

Build and test commands: see the [README](README.md#development).

## Releases

One tag versions everything: the Go module, the `durarun` npm package and the container image. Maintainers release from a clean `main`:

```sh
cd sdk
bun run version:bump prerelease   # or patch, minor, major, preminor
version="v$(jq -r .version package.json)"
git commit -am "Release $version"
git tag "$version"
git push origin main "$version"
```

The `release` workflow checks that the tag matches `sdk/package.json`, then publishes the npm package with provenance and pushes the image to `ghcr.io`. A pre-release version is published under the `next` tag.

## License

Contributions are licensed under the Apache License 2.0, the same license as this repository.

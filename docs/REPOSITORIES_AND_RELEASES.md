# Repositories and release updates

## Official public repository

The supported public distribution is:

<https://github.com/tangyu0007/GPT-Free-Sign-up>

This repository has its own clean Git history. It is generated from a separate
private source repository after build and boundary checks; the private Git
history is never merged, mirrored, or pushed here.

## What is public

The public distribution contains:

- the Python application and compatibility layer;
- the web interface and JavaScript assets;
- public platform adapters, tests, and API documentation;
- compiled Windows Rust engine artifacts;
- a package manifest with file sizes and SHA-256 hashes.

The public distribution intentionally excludes:

- Rust `.rs` source files and Cargo manifests;
- private Rust and native-library build projects;
- private deployment and production-operation scripts;
- credentials, runtime configuration, account data, databases, logs, and
  private Git history.

The compiled Rust engine is distributed under
`rust-panel/BINARY_LICENSE.md`. Other project source files use the root
`LICENSE` unless a third-party component states a different license.

## Updating an installed checkout

For a clean checkout that has no local changes:

```powershell
git status --short
git pull --ff-only origin main
```

Do not overwrite local runtime configuration or data with files from another
machine. Before replacing a running installation, stop the service, preserve
its database and private configuration, and verify the release in a separate
directory.

The current package inventory is recorded in
`PUBLIC_PACKAGE_MANIFEST.json`. Consumers can compare the SHA-256 values in
that file before deployment. A release must contain the engine binary and its
matching native Sentinel library; mixing artifacts from different releases is
unsupported.

## Maintainer release rule

Maintainers make changes in the private source repository, run tests, rebuild
the Rust artifacts, generate a fresh public tree, review the complete public
diff, and only then commit to this repository. The public repository must
never be used as the authoritative source for the private Rust engine.

Changes proposed against public Python, JavaScript, documentation, or tests
must first be reconciled into the private authoritative repository. The next
public tree is then regenerated; the two repositories' unrelated histories
must not be merged.

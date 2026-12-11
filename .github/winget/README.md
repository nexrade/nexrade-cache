# Publishing to winget

`winget install Nexrade.nexrade-cache` installs the MSI from the GitHub
release. The Windows Package Manager community repository
([microsoft/winget-pkgs](https://github.com/microsoft/winget-pkgs)) holds one
manifest directory per version; a new version means a pull request there
adding that directory.

## First submission (once)

`wingetcreate update`, which the release workflow uses, only works for a
package that already exists in winget-pkgs. Adding it is a one-time manual
step, run from Windows with `winget` available:

```powershell
# -DryRun builds and validates the manifests without submitting.
.github/winget/submit-first.ps1 -Version 1.4.8 -DryRun

# Then submit for real. Omit -Token to be prompted for it.
.github/winget/submit-first.ps1 -Version 1.4.8 -Token <github-pat>
```

The token is a GitHub **classic** personal access token with the `repo`
scope, as required by wingetcreate. It is used for that one command and is
not stored.

The pull request is opened against `microsoft/winget-pkgs` from a fork of
it under the token's account. Microsoft's validation bot checks the
manifest and the installer; a brand-new package also goes through a manual
review, which can take several days. `winget install` resolves the package
once the pull request is merged and the winget source has synced.

## Every later release

The [Publish to winget](../workflows/winget.yml) workflow runs after the
Release workflow completes for a `v*` tag. It downloads the release's MSIs,
builds and validates the manifests with `build-manifest.ps1`, then runs
`wingetcreate update Nexrade.nexrade-cache --urls <x64.msi> <arm64.msi>
--version <version> --submit`, which opens the pull request.

It needs the repository secret `WINGET_CREATE_GITHUB_TOKEN`: a classic PAT
with the `repo` scope belonging to an account that can fork
winget-pkgs. Without it the workflow stops with a message saying so.

To publish a past release by hand, run the workflow from the Actions tab
and pass the tag.

## Manifests

`build-manifest.ps1` renders [templates/](templates/) into
`Nexrade.nexrade-cache/<version>/`:

| File | Holds |
|---|---|
| `Nexrade.nexrade-cache.yaml` | version and default locale |
| `Nexrade.nexrade-cache.installer.yaml` | installer URL, SHA-256, ProductCode per architecture |
| `Nexrade.nexrade-cache.locale.en-US.yaml` | publisher, description, tags, release notes URL |

Per-version values come from the release itself rather than the templates:
the script downloads each MSI, checks it against the published `.sha256`,
and reads `ProductCode` and `ProductVersion` from the MSI database. The
MSI's `ProductCode` changes with every build, so it cannot be a constant;
`UpgradeCode` is read from [main.wxs](../../nexrade-cli/wix/main.wxs), the
same value the installer registers.

Edit descriptions or tags in the templates, not in generated manifests.

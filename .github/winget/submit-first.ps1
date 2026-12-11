<#
.SYNOPSIS
Opens the first winget pull request for nexrade-cache.

.DESCRIPTION
`wingetcreate update` can only update a package that already exists in
microsoft/winget-pkgs. This script handles the one-time job of adding it:
it builds the manifests with build-manifest.ps1, validates them, and
submits them with `wingetcreate submit`.

Run it once from a Windows machine with winget available. Later releases
are published by the "Publish to winget" release workflow.

Requires a GitHub classic personal access token with the `repo` scope,
passed as -Token. The token is used only for this one submission.
#>
[CmdletBinding()]
param(
    # Version to publish, without the leading "v".
    [Parameter(Mandatory = $true)]
    [string] $Version,

    # GitHub classic PAT with the `repo` scope. Leave it out to be
    # prompted; the token is never written to disk or logged.
    [string] $Token,

    # Build and validate the manifests but do not submit them.
    [switch] $DryRun
)

$ErrorActionPreference = 'Stop'

if (-not (Get-Command winget -ErrorAction SilentlyContinue)) {
    throw 'winget is not available. Run this on Windows 10 1709 or later with the App Installer package.'
}

# Keep the download cache and the generated manifests separate: the MSI
# cache is keyed by version so a retry does not re-download, while the
# manifest directory must contain only the three files winget-pkgs expects.
$downloadDir = Join-Path $env:TEMP ("nexrade-winget-msi-" + ($Version -replace '\.', '_'))
$manifestRoot = Join-Path $env:TEMP "nexrade-winget-out"

& (Join-Path $PSScriptRoot 'build-manifest.ps1') -Version $Version -OutDir $manifestRoot -Validate -DownloadDir $downloadDir

# The manifests land in <root>/Nexrade.nexrade-cache/<version>; that is
# the directory wingetcreate submits.
$manifestDir = Join-Path $manifestRoot "Nexrade.nexrade-cache\$Version"

if ($DryRun) {
    Write-Host "Dry run: manifests validated and written to $manifestDir. Nothing was submitted."
    return
}

if (-not $Token) {
    $secure = Read-Host -AsSecureString 'GitHub PAT (repo scope)'
    $Token = [System.Net.NetworkCredential]::new('', $secure).Password
}
if (-not $Token) { throw 'A GitHub token is required to submit.' }

$wingetcreate = Get-Command wingetcreate -ErrorAction SilentlyContinue
if (-not $wingetcreate) {
    Write-Host 'wingetcreate is not installed; installing it with winget.'
    winget install --id Microsoft.WingetCreate --exact --silent --accept-source-agreements --accept-package-agreements
    # wingetcreate installs as a WindowsApps app-execution alias; refresh
    # PATH so this session sees it without a restart.
    $env:PATH = [Environment]::GetEnvironmentVariable('PATH', 'Machine') + ';' + [Environment]::GetEnvironmentVariable('PATH', 'User')
}
if (-not (Get-Command wingetcreate -ErrorAction SilentlyContinue)) {
    throw 'wingetcreate could not be installed. Install it with: winget install Microsoft.WingetCreate'
}

$prTitle = "New package: Nexrade.nexrade-cache version $Version"
Write-Host "Submitting manifests from $manifestDir with title '$prTitle'"
wingetcreate submit $manifestDir --token $Token --prtitle $prTitle
if ($LASTEXITCODE -ne 0) {
    throw "wingetcreate submit failed with exit code $LASTEXITCODE"
}

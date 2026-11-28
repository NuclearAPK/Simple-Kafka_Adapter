# Builds SimpleKafka1C.so for Astra Linux 1.8 inside a container and copies the
# library and its build-info to out/astra18 on the host.
#
#   pwsh docker/astra18/build.ps1
#   pwsh docker/astra18/build.ps1 -Version 1.10.3 -Test

[CmdletBinding()]
param(
    [string]$Output = "out/astra18",
    [string]$Version,
    [string]$VcpkgRef = "aa2d37682e3318d93aef87efa7b0e88e81cd3d59",
    [string]$AstraImage = "registry.astralinux.ru/library/astra/ubi18:1.8.6",
    # Run the tests inside the Astra image (needs docker/kafka-ssl and a broker on 127.0.0.1:9092)
    [switch]$Test
)

$ErrorActionPreference = "Stop"
$repoRoot = Resolve-Path (Join-Path $PSScriptRoot "../..")

Push-Location $repoRoot
try {
    if (-not $Version) {
        $Version = (Select-String -Path src/SimpleKafka1C.h -Pattern 'Version\[\]\s*=\s*u8"([^"]+)"').Matches[0].Groups[1].Value
    }
    $commit = (git rev-parse --short HEAD).Trim()

    docker build -f docker/astra18/Dockerfile --target artifact --output $Output `
        --build-arg VCPKG_REF=$VcpkgRef --build-arg VER=$Version --build-arg COMMIT=$commit .
    if ($LASTEXITCODE -ne 0) { throw "docker build failed with exit code $LASTEXITCODE" }

    if ($Test) {
        $testBin = Join-Path $Output "tests"
        docker build -f docker/astra18/Dockerfile --target tests --output $testBin --build-arg VCPKG_REF=$VcpkgRef .
        if ($LASTEXITCODE -ne 0) { throw "docker build (tests) failed with exit code $LASTEXITCODE" }
        $out = (Resolve-Path $Output).Path
        docker run --rm --network host `
            -v "${out}:/o" -v "$((Resolve-Path $testBin).Path):/b" -v "$($repoRoot.Path):/r" `
            $AstraImage sh -c "chmod +x /b/*; sh /r/docker/astra18/run-tests.sh"
        if ($LASTEXITCODE -ne 0) { throw "tests failed with exit code $LASTEXITCODE" }
    }

    Write-Host ""
    Write-Host "Artifacts in $Output :"
    Get-ChildItem $Output -File | Format-Table Name, Length, LastWriteTime
}
finally {
    Pop-Location
}

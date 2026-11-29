$ErrorActionPreference = 'Stop'
Push-Location $PSScriptRoot
try {
    dotnet run --project lab/LiveLab/LiveLab.csproj
    if ($LASTEXITCODE) { throw 'Live stand failed.' }
} finally {
    Pop-Location
}

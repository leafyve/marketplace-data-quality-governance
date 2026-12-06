param([string]$Workspace)
$ErrorActionPreference = 'Stop'
Push-Location -LiteralPath $PSScriptRoot
try {
    $Python = Join-Path $PSScriptRoot '.venv/Scripts/python.exe'
    if (-not (Test-Path -LiteralPath $Python)) {
        & py -3.12 -m venv .venv
        if ($LASTEXITCODE -ne 0) { throw 'Creating the Python 3.12 environment failed.' }
    }
    & $Python -c "import dagster, dbt.cli.main, duckdb, filelock, pytest, streamlit" 2>$null
    if ($LASTEXITCODE -ne 0) {
        & $Python -m pip install -r requirements.txt
        if ($LASTEXITCODE -ne 0) { throw 'Dependency installation failed.' }
    }
    if (-not $Workspace) {
        $Workspace = Join-Path $PSScriptRoot "workspace/demo-$([Guid]::NewGuid().ToString('N').Substring(0,8))"
    }
    & $Python -m marketplace.cli --workspace $Workspace demo
    if ($LASTEXITCODE -ne 0) { throw 'The portfolio demo failed.' }
} finally {
    Pop-Location
}

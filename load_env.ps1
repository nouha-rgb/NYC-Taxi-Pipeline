# Load private local database credentials for the current PowerShell session.
# This script never contains or prints the credentials.
$envFile = Join-Path $PSScriptRoot ".env"
if (-not (Test-Path -LiteralPath $envFile -PathType Leaf)) {
    throw "Missing .env; create it from .env.example and enter local credentials."
}
$credentialMap = @{}
Get-Content -LiteralPath $envFile | ForEach-Object {
    if ($_ -match '^\s*(POSTGRES_PASSWORD|MONGO_INITDB_ROOT_PASSWORD)\s*=\s*(.+?)\s*$') {
        $value = $Matches[2].Trim()
        if ($value.Length -ge 2 -and (
            ($value.StartsWith('"') -and $value.EndsWith('"')) -or
            ($value.StartsWith("'") -and $value.EndsWith("'"))
        )) {
            $value = $value.Substring(1, $value.Length - 2)
        }
        $credentialMap[$Matches[1]] = $value
    }
}
foreach ($key in @("POSTGRES_PASSWORD", "MONGO_INITDB_ROOT_PASSWORD")) {
    if ([string]::IsNullOrWhiteSpace($credentialMap[$key]) -or
        $credentialMap[$key] -eq "change_me") {
        throw "Missing or placeholder value for $key in .env."
    }
}
$env:POSTGRES_PASSWORD = $credentialMap["POSTGRES_PASSWORD"]
$env:MONGO_INITDB_ROOT_PASSWORD = $credentialMap["MONGO_INITDB_ROOT_PASSWORD"]
$env:MONGO_PASSWORD = $credentialMap["MONGO_INITDB_ROOT_PASSWORD"]
Write-Host "Database credentials loaded for this terminal (values hidden)."

param([Parameter(Mandatory)][string]$Path)

$ErrorActionPreference = 'Stop'
$resolved = [IO.Path]::GetFullPath($Path)
if ([IO.Path]::GetExtension($resolved) -ne '.accdb' -or (Test-Path -LiteralPath $resolved)) {
    throw 'Choose a new .accdb file for the connector fixture.'
}
if (-not (Test-Path -LiteralPath ([IO.Path]::GetDirectoryName($resolved)) -PathType Container)) {
    throw 'The fixture directory must already exist.'
}
$catalog = New-Object -ComObject ADOX.Catalog
$connection = $null
try {
    $null = $catalog.Create("Provider=Microsoft.ACE.OLEDB.16.0;Data Source=$resolved;")
    $connection = $catalog.ActiveConnection
    $null = $connection.Execute('CREATE TABLE connector_validation (id INTEGER, private_note TEXT(40))')
    $null = $connection.Execute("INSERT INTO connector_validation VALUES (1, 'fixture')")
    $null = $connection.Execute("INSERT INTO connector_validation VALUES (2, 'fixture')")
} finally {
    if ($connection) {
        $connection.Close()
        $null = [Runtime.InteropServices.Marshal]::FinalReleaseComObject($connection)
    }
    $null = [Runtime.InteropServices.Marshal]::FinalReleaseComObject($catalog)
}
Write-Output $resolved

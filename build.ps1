# 编译和发布都走 D 盘，避免占用 C 盘。
$ErrorActionPreference = "Stop"
New-Item -ItemType Directory -Force -Path "D:\dotnet-cache\temp","D:\dotnet-cache\cli","D:\dotnet-cache\packages","D:\dotnet-cache\http","D:\FileCross\app" | Out-Null
$env:TEMP = "D:\dotnet-cache\temp"
$env:TMP = "D:\dotnet-cache\temp"
$env:DOTNET_ROOT = "D:\dotnet"
$env:DOTNET_CLI_HOME = "D:\dotnet-cache\cli"
$env:NUGET_PACKAGES = "D:\dotnet-cache\packages"
$env:NUGET_HTTP_CACHE_PATH = "D:\dotnet-cache\http"
$env:DOTNET_CLI_TELEMETRY_OPTOUT = "1"
$env:DOTNET_NOLOGO = "1"
$env:PATH = "D:\dotnet;" + $env:PATH

$project = Join-Path $PSScriptRoot "FileCross\FileCross.csproj"
& "D:\dotnet\dotnet.exe" publish $project -c Release -r win-x64 --self-contained true -p:PublishSingleFile=false -o "D:\FileCross\app"
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
Write-Host "已发布到 D:\FileCross\app\FileCross.exe"

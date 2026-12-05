param([int]$Workers=4,[int]$Slots=16)
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$bin = Join-Path $root '.toolchain/bench-services'
New-Item -ItemType Directory -Force $bin | Out-Null
if (-not $env:DATABASE_URL) { throw 'Set DATABASE_URL to an isolated database.' }
if (-not $env:BENCHMARK_URL) { $env:BENCHMARK_URL='http://localhost:8080' }
$env:WORKER_SLOTS=[string]$Slots
$env:API_RATE_PER_MINUTE='30000'
$env:BENCHMARK_DATABASE_URL=$env:DATABASE_URL
$go='go'
if (Test-Path "$root/.toolchain/go/bin/go.exe") {
  $go="$root/.toolchain/go/bin/go.exe"
  $env:GOMODCACHE="$root/.toolchain/mod-cache"
  $env:GOCACHE="$root/.toolchain/build-cache"
}
$names=@('registry','scheduler','notification','gateway','worker')
Push-Location $root
$services=@()
try {
  foreach ($name in $names) {
    & $go build -o "$bin/$name.exe" "./cmd/$name"
    if ($LASTEXITCODE -ne 0) { throw "Build failed for $name." }
  }
  & $go build -o "$bin/load.exe" ./benchmarks/load
  if ($LASTEXITCODE -ne 0) { throw 'Load generator build failed.' }
  foreach ($name in $names[0..3]) {
    $services+=Start-Process -WindowStyle Hidden -FilePath "$bin/$name.exe" -PassThru -RedirectStandardOutput "$bin/$name.log" -RedirectStandardError "$bin/$name.err"
  }
  Start-Sleep -Seconds 2
  $initialWorkers=[Math]::Min(2,$Workers)
  for ($i=0; $i -lt $initialWorkers; $i++) {
    $services+=Start-Process -WindowStyle Hidden -FilePath "$bin/worker.exe" -PassThru -RedirectStandardOutput "$bin/worker-$i.log" -RedirectStandardError "$bin/worker-$i.err"
  }
  $cases=@(@{Tasks=100; Users=1; Concurrency=4},@{Tasks=1000; Users=2; Concurrency=12},@{Tasks=10000; Users=4; Concurrency=24})
  foreach ($case in $cases) {
    if ($case.Tasks -eq 1000) {
      for ($i=$initialWorkers; $i -lt $Workers; $i++) {
        $services+=Start-Process -WindowStyle Hidden -FilePath "$bin/worker.exe" -PassThru -RedirectStandardOutput "$bin/worker-$i.log" -RedirectStandardError "$bin/worker-$i.err"
      }
    }
    Start-Sleep -Seconds 2
    $activeWorkers=if ($case.Tasks -eq 100) { $initialWorkers } else { $Workers }
    Write-Output "Workers=$activeWorkers Slots=$Slots Tasks=$($case.Tasks)"
    & "$bin/load.exe" -url $env:BENCHMARK_URL -tasks $case.Tasks -users $case.Users -concurrency $case.Concurrency
    if ($LASTEXITCODE -ne 0) { throw 'Load run failed.' }
  }
} finally {
  foreach ($service in $services) {
    if (-not $service.HasExited) { Stop-Process -Id $service.Id }
  }
  Pop-Location
}

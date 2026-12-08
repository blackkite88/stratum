# ===================================================
# VORTEX - Concurrent Multithreading Test
# ===================================================

Write-Host "========================================" -ForegroundColor Cyan
Write-Host "  VORTEX - Multithreading & Concurrency Test" -ForegroundColor Cyan
Write-Host "========================================" -ForegroundColor Cyan

# Ensure clean state
Write-Host "`n[STEP 1] Stopping existing brokers..." -ForegroundColor Yellow
Stop-Process -Name "kafka_broker" -ErrorAction SilentlyContinue
Start-Sleep -Seconds 2

# Cleanup data directory to start fresh
Write-Host "`n[STEP 2] Cleaning test data..." -ForegroundColor Yellow
if (Test-Path "data") {
    Remove-Item -Force -Recurse data\* -ErrorAction SilentlyContinue
}
New-Item -ItemType Directory -Path "data\meta" -Force | Out-Null
New-Item -ItemType Directory -Path "data\offsets" -Force | Out-Null
New-Item -ItemType Directory -Path "data\metadata" -Force | Out-Null

# Define Send-Cmd helper
function Send-Cmd($cmd) {
    try {
        $tcp = New-Object System.Net.Sockets.TcpClient
        $tcp.Connect("localhost", 9092)
        $stream = $tcp.GetStream()
        $w = New-Object System.IO.StreamWriter($stream)
        $w.WriteLine($cmd)
        $w.Flush()
        Start-Sleep -Milliseconds 100
        $r = New-Object System.IO.StreamReader($stream)
        $resp = $r.ReadLine()
        $tcp.Close()
        return $resp
    } catch {
        return "ERROR: $_"
    }
}

# Start broker in background
Write-Host "`n[STEP 3] Starting VORTEX Broker..." -ForegroundColor Yellow
$brokerPath = "C:\Users\Piyush\Desktop\kafkaclone\kafka_broker.exe"
$projectPath = "C:\Users\Piyush\Desktop\kafkaclone"
Start-Process -FilePath $brokerPath -WorkingDirectory $projectPath -WindowStyle Hidden
Start-Sleep -Seconds 4

# Check broker status
$proc = Get-Process -Name "kafka_broker" -ErrorAction SilentlyContinue
if ($proc) {
    Write-Host "  [OK] Broker is running (PID: $($proc.Id))" -ForegroundColor Green
} else {
    Write-Host "  [FAIL] Broker failed to start!" -ForegroundColor Red
    exit 1
}

# Create Test Topic with 3 partitions
Write-Host "`n[STEP 4] Creating topic 'concurrency_test'..." -ForegroundColor Yellow
$result = Send-Cmd "CREATE_TOPIC concurrency_test 3"
if ($result -eq "OK") {
    Write-Host "  [OK] Topic 'concurrency_test' created" -ForegroundColor Green
} else {
    Write-Host "  [FAIL] Failed to create topic: $result" -ForegroundColor Red
    exit 1
}

# ===================================================
# Launch Parallel Producers and Consumers
# ===================================================
Write-Host "`n[STEP 5] Spawning concurrent background workers..." -ForegroundColor Yellow

$jobCount = 8
$msgsPerJob = 15
Write-Host "  Launching $jobCount parallel jobs producing $msgsPerJob messages each..." -ForegroundColor Gray

# Define scriptblock to execute in background processes
$producerScript = {
    param($jobId, $msgsPerJob)
    
    # Simple send helper inside scriptblock context
    function Send-BackgroundCmd($cmd) {
        try {
            $tcp = New-Object System.Net.Sockets.TcpClient
            $tcp.Connect("localhost", 9092)
            $stream = $tcp.GetStream()
            $w = New-Object System.IO.StreamWriter($stream)
            $w.WriteLine($cmd)
            $w.Flush()
            $r = New-Object System.IO.StreamReader($stream)
            $resp = $r.ReadLine()
            $tcp.Close()
            return $resp
        } catch {
            return "ERROR: $_"
        }
    }

    $successCount = 0
    for ($i = 1; $i -le $msgsPerJob; $i++) {
        $msg = "Job$jobId-Msg$i"
        $key = "key-$jobId-$i"
        $response = Send-BackgroundCmd "PRODUCE concurrency_test $key $msg"
        if ($response -match "OK") {
            $successCount++
        }
        # Artificial micro-delay to interleave requests from different jobs
        Start-Sleep -Milliseconds (Get-Random -Minimum 5 -Maximum 20)
    }
    return [PSCustomObject]@{
        JobId = $jobId
        SuccessCount = $successCount
    }
}

# Concurrently run metadata checker
$metadataScript = {
    function Send-BackgroundCmd($cmd) {
        try {
            $tcp = New-Object System.Net.Sockets.TcpClient
            $tcp.Connect("localhost", 9092)
            $stream = $tcp.GetStream()
            $w = New-Object System.IO.StreamWriter($stream)
            $w.WriteLine($cmd)
            $w.Flush()
            $r = New-Object System.IO.StreamReader($stream)
            $resp = $r.ReadLine()
            $tcp.Close()
            return $resp
        } catch { return "ERROR: $_" }
    }
    
    $queryCount = 0
    for ($i = 0; $i -lt 15; $i++) {
        $resp = Send-BackgroundCmd "METADATA concurrency_test"
        if ($resp -match "concurrency_test") {
            $queryCount++
        }
        Start-Sleep -Milliseconds 15
    }
    return $queryCount
}

# Start the jobs
$jobs = @()
for ($id = 1; $id -le $jobCount; $id++) {
    $jobs += Start-Job -ScriptBlock $producerScript -ArgumentList @($id, $msgsPerJob)
}
# Start metadata consumer job
$metaJob = Start-Job -ScriptBlock $metadataScript

Write-Host "  All background jobs running. Waiting for completion..." -ForegroundColor Gray
$jobs | Wait-Job | Out-Null
$metaJob | Wait-Job | Out-Null

Write-Host "  [OK] All concurrent jobs completed!" -ForegroundColor Green

# ===================================================
# Gather Results
# ===================================================
Write-Host "`n[STEP 6] Gathering concurrent worker metrics..." -ForegroundColor Yellow

$totalProduced = 0
foreach ($j in $jobs) {
    $out = Receive-Job -Job $j
    if ($out) {
        Write-Host "  Job $($out.JobId): Successfully produced $($out.SuccessCount)/$msgsPerJob messages" -ForegroundColor Gray
        $totalProduced += $out.SuccessCount
    }
    Remove-Job $j
}

$metaQueries = Receive-Job -Job $metaJob
Remove-Job $metaJob
Write-Host "  Concurrent Metadata Queries succeeded: $metaQueries times" -ForegroundColor Gray

# Total messages expected = jobCount * msgsPerJob
$expected = $jobCount * $msgsPerJob
Write-Host "`n  Total Expected Messages: $expected" -ForegroundColor Cyan
Write-Host "  Total Successfully Acknowledged: $totalProduced" -ForegroundColor Cyan

# ===================================================
# Read Logs and Verify Log Integrity
# ===================================================
Write-Host "`n[STEP 7] Verifying physical log and index entries on disk..." -ForegroundColor Yellow

# Count lines in files
$physicalMessageCount = 0
for ($p = 0; $p -lt 3; $p++) {
    $logFile = "data\concurrency_test-$p.log"
    if (Test-Path $logFile) {
        $lines = Get-Content $logFile
        $count = ($lines | Measure-Object -Line).Lines
        Write-Host "  Partition $p Log: $count messages written" -ForegroundColor Gray
        $physicalMessageCount += $count
    } else {
        Write-Host "  Partition $p Log: File not found!" -ForegroundColor Red
    }
}

Write-Host "  Total physical log messages found: $physicalMessageCount" -ForegroundColor Cyan

# Verify index files sizes
$indexChecks = $true
for ($p = 0; $p -lt 3; $p++) {
    $idxFile = "data\concurrency_test-$p.index"
    if (Test-Path $idxFile) {
        $size = (Get-Item $idxFile).Length
        $entries = $size / 16
        Write-Host "  Partition $p Index: $entries entries ($size bytes)" -ForegroundColor Gray
        if ($size % 16 -ne 0) {
            $indexChecks = $false
        }
    }
}

# Cleanup running broker
Stop-Process -Name "kafka_broker" -ErrorAction SilentlyContinue

# ===================================================
# Final Result
# ===================================================
Write-Host "`n========================================" -ForegroundColor Cyan
Write-Host "  MULTITHREADING EVALUATION SUMMARY" -ForegroundColor Cyan
Write-Host "========================================" -ForegroundColor Cyan

$success = $true
if ($totalProduced -ne $expected) {
    Write-Host "  [FAIL] Broker dropped or failed to acknowledge some messages!" -ForegroundColor Red
    $success = $false
} else {
    Write-Host "  [OK] Multi-client concurrency is functional: no dropped messages." -ForegroundColor Green
}

if ($physicalMessageCount -ne $expected) {
    Write-Host "  [FAIL] Physical logs don't match expected message count!" -ForegroundColor Red
    $success = $false
} else {
    Write-Host "  [OK] Data integrity verified: physical logs are complete." -ForegroundColor Green
}

if (-not $indexChecks) {
    Write-Host "  [FAIL] Some index files are malformed (not multiples of 16 bytes)!" -ForegroundColor Red
    $success = $false
} else {
    Write-Host "  [OK] Binary index files are valid." -ForegroundColor Green
}

if ($success) {
    Write-Host "`n✅ SUCCESS: The broker successfully handled multiple concurrent threads/producers and metadata queries without crashing or dropping messages!" -ForegroundColor Green
} else {
    Write-Host "`n❌ FAILURE: Concurrency issues detected!" -ForegroundColor Red
}
Write-Host "========================================" -ForegroundColor Cyan

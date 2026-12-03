[CmdletBinding()]
param(
    [string]$ResultsDir = 'data/offline_ocr/results/worker1',
    [string]$ManifestPath = 'data/offline_ocr/worker1_manifest.jsonl',
    [string]$WorkerName = 'worker1',
    [string]$RunId = '',
    [string]$MinioBucket = 'big-data-capstone-lakehouse',
    [string]$MinioPrefix = '',
    [int]$FilesPerCommit = 50,
    [switch]$SkipUpload,
    [switch]$SkipBuildImport
)

$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
Push-Location $repo
try {
    if (-not $RunId) { $RunId = "offline-ocr-$WorkerName-$(Get-Date -Format 'yyyyMMdd')" }
    if (-not $MinioPrefix) { $MinioPrefix = "staging/offline-ocr/$WorkerName" }
    if ($WorkerName -notmatch '^[a-z0-9][a-z0-9-]{0,20}$') { throw 'WorkerName must be a short lowercase slug.' }
    if ($RunId -notmatch '^[a-zA-Z0-9][a-zA-Z0-9._-]{0,90}$') { throw 'RunId contains unsupported characters.' }
    if ($MinioPrefix -notmatch '^staging/offline-ocr/[a-z0-9][a-z0-9-]{0,20}$') {
        throw 'MinioPrefix must be the exact temporary staging/offline-ocr/<worker> prefix so cleanup stays scoped.'
    }
    if ($FilesPerCommit -lt 1) { throw 'FilesPerCommit must be positive.' }

    $resultPath = (Resolve-Path $ResultsDir).Path
    $manifest = (Resolve-Path $ManifestPath).Path
    $files = @(Get-ChildItem -LiteralPath $resultPath -File -Filter '*.jsonl')
    $manifestDocs = @(Get-Content -LiteralPath $manifest | Where-Object { $_.Trim() })
    if ($files.Count -ne $manifestDocs.Count) {
        throw "Result count ($($files.Count)) does not match manifest document count ($($manifestDocs.Count))."
    }
    $errorFile = Join-Path $resultPath 'errors.json'
    if (Test-Path $errorFile) {
        $errors = Get-Content -LiteralPath $errorFile -Raw | ConvertFrom-Json
        if (@($errors).Count -gt 0) { throw "OCR errors are recorded in $errorFile; fix/retry them before ingest." }
    }

    $dotenv = @{}
    foreach ($line in Get-Content -LiteralPath 'airflow/.env') {
        if ($line -match '^\s*([A-Za-z_][A-Za-z0-9_]*)=(.*)$') {
            $dotenv[$matches[1]] = $matches[2].Trim().Trim('"').Trim("'")
        }
    }
    foreach ($key in 'MINIO_ENDPOINT','MINIO_ACCESS_KEY','MINIO_SECRET_KEY') {
        if (-not $dotenv.ContainsKey($key) -or -not $dotenv[$key]) { throw "Missing $key in airflow/.env." }
    }
    $env:MINIO_ENDPOINT = $dotenv.MINIO_ENDPOINT -replace 'host\.docker\.internal', 'localhost'
    $env:MINIO_ACCESS_KEY = $dotenv.MINIO_ACCESS_KEY
    $env:MINIO_SECRET_KEY = $dotenv.MINIO_SECRET_KEY
    $env:MINIO_REGION = if ($dotenv.MINIO_REGION) { $dotenv.MINIO_REGION } else { 'us-east-1' }

    $python = (Resolve-Path 'data/offline_ocr/.venv/Scripts/python.exe').Path
    & $python -c 'import boto3' 2>$null
    if ($LASTEXITCODE -ne 0) {
        & $python -m pip install -r spark/requirements-upload.txt
        if ($LASTEXITCODE -ne 0) { throw 'Could not install the MinIO upload dependency.' }
    }
    if (-not $SkipUpload) {
        & $python spark/upload_offline_bronze.py --input-dir $resultPath --manifest $manifest `
            --bucket $MinioBucket --prefix $MinioPrefix
        if ($LASTEXITCODE -ne 0) { throw 'Uploading/validating offline OCR results failed.' }
    }

    $image = 'big-data-capstone/spark-bronze:0.2.37'
    if (-not $SkipBuildImport) {
        & powershell.exe -ExecutionPolicy Bypass -File 'spark/build-bronze.ps1'
        if ($LASTEXITCODE -ne 0) { throw 'Building the Spark runtime image failed.' }
    }

    $nodeJson = & kubectl --context k3d-big-data-capstone get nodes -o json
    if ($LASTEXITCODE -ne 0) { throw 'Could not reach the project Kubernetes cluster.' }
    $nodes = ($nodeJson | ConvertFrom-Json).items
    if (-not $nodes -or @($nodes | Where-Object { $_.status.conditions | Where-Object { $_.type -eq 'Ready' -and $_.status -eq 'True' } }).Count -ne $nodes.Count) {
        throw 'All k3d-big-data-capstone nodes must be Ready before Spark starts.'
    }
    & kubectl --context k3d-big-data-capstone -n big-data-capstone get secret bronze-runtime *> $null
    if ($LASTEXITCODE -ne 0) { throw 'Kubernetes Secret bronze-runtime is missing.' }

    function Invoke-SparkPod([string]$Step, [string[]]$SparkArgs) {
        $pod = "offline-$WorkerName-$Step"
        $podPath = Join-Path '.local' "offline-$WorkerName-$Step.yaml"
        if (Test-Path $podPath) { Remove-Item -LiteralPath $podPath -Force }
        $existing = ''
        try {
            $existing = & kubectl --context k3d-big-data-capstone -n big-data-capstone get pod $pod -o json 2>$null
        } catch {
            $existing = ''
        }
        if ($LASTEXITCODE -eq 0) {
            $phase = ($existing | ConvertFrom-Json).status.phase
            if ($phase -in @('Pending','Running')) { throw "Pod $pod is already $phase; refusing to start a duplicate." }
            & kubectl --context k3d-big-data-capstone -n big-data-capstone delete pod $pod --wait=true | ForEach-Object { Write-Host $_ }
            if ($LASTEXITCODE -ne 0) { throw "Could not clear previous pod $pod." }
        }
        $yamlArgs = ($SparkArgs | ForEach-Object { '        - ' + (ConvertTo-Json -InputObject $_ -Compress) }) -join "`n"
        $yaml = @"
apiVersion: v1
kind: Pod
metadata:
  name: $pod
  namespace: big-data-capstone
  labels:
    app: offline-lakehouse
    worker: $WorkerName
    step: $Step
spec:
  restartPolicy: Never
  containers:
    - name: spark
      image: $image
      imagePullPolicy: Never
      command:
        - /opt/spark/bin/spark-submit
      args:
$yamlArgs
      env:
        - name: LAKEHOUSE_BUCKET
          value: $MinioBucket
        - name: MINIO_REGION
          value: $env:MINIO_REGION
        - name: AWS_REGION
          value: $env:MINIO_REGION
        - name: HOME
          value: /tmp/spark-home
        - name: TMPDIR
          value: /tmp/offline-ocr-tmp
        - name: MINIO_ENDPOINT
          valueFrom:
            secretKeyRef:
              name: bronze-runtime
              key: MINIO_ENDPOINT
        - name: MINIO_ACCESS_KEY
          valueFrom:
            secretKeyRef:
              name: bronze-runtime
              key: MINIO_ACCESS_KEY
        - name: MINIO_SECRET_KEY
          valueFrom:
            secretKeyRef:
              name: bronze-runtime
              key: MINIO_SECRET_KEY
        - name: AWS_ACCESS_KEY_ID
          valueFrom:
            secretKeyRef:
              name: bronze-runtime
              key: MINIO_ACCESS_KEY
        - name: AWS_SECRET_ACCESS_KEY
          valueFrom:
            secretKeyRef:
              name: bronze-runtime
              key: MINIO_SECRET_KEY
        - name: NESSIE_URI
          valueFrom:
            secretKeyRef:
              name: bronze-runtime
              key: NESSIE_URI
        - name: MINIO_USE_SSL
          value: "false"
        - name: SPARK_LOCAL_MODE
          value: "true"
      resources:
        requests:
          cpu: "1"
          memory: 2Gi
        limits:
          cpu: "2"
          memory: 6Gi
      volumeMounts:
        - name: work
          mountPath: /tmp/offline-ocr-tmp
  volumes:
    - name: work
      emptyDir:
        sizeLimit: 2Gi
"@
        [System.IO.File]::WriteAllText($podPath, $yaml, [System.Text.UTF8Encoding]::new($false))
        & kubectl --context k3d-big-data-capstone apply -f $podPath | ForEach-Object { Write-Host $_ }
        if ($LASTEXITCODE -ne 0) { throw "Could not create Spark pod $pod." }
        Remove-Item -LiteralPath $podPath -Force -ErrorAction SilentlyContinue
        Write-Host "Waiting for Spark step $Step in pod $pod..."
        $phase = ''
        for ($i = 0; $i -lt 360; $i++) {
            $phase = & kubectl --context k3d-big-data-capstone -n big-data-capstone get pod $pod -o jsonpath='{.status.phase}' 2>$null
            if ($LASTEXITCODE -eq 0 -and $phase -in @('Succeeded','Failed')) { break }
            Start-Sleep -Seconds 3
        }
        if ($phase -ne 'Succeeded') {
            & kubectl --context k3d-big-data-capstone -n big-data-capstone describe pod $pod
            & kubectl --context k3d-big-data-capstone -n big-data-capstone logs pod/$pod --all-containers=true --tail=120
            throw "Spark step $Step ended with phase '$phase'; inspect pod $pod and its logs."
        }
        Write-Host "Spark step $Step completed."
        & kubectl --context k3d-big-data-capstone -n big-data-capstone logs pod/$pod --tail=160
        & kubectl --context k3d-big-data-capstone -n big-data-capstone delete pod $pod --wait=true | ForEach-Object { Write-Host $_ }
        if ($LASTEXITCODE -ne 0) { throw "Could not remove completed Spark pod $pod." }
        return $pod
    }

    $inputUri = "s3://$MinioBucket/$($MinioPrefix.Trim('/'))/pages/"
    $common = @('--master','local[2]','--driver-class-path','/opt/spark/extra-jars/*',
        '--conf','spark.driver.memory=4g',
        '--conf','spark.driver.host=127.0.0.1','--conf','spark.driver.bindAddress=127.0.0.1',
        '--conf','spark.sql.shuffle.partitions=12',
        '--conf','spark.default.parallelism=4','--conf','spark.ui.enabled=false')

    $cleanupUri = "s3://$MinioBucket/$($MinioPrefix.Trim('/'))/"
    $null = Invoke-SparkPod 'bronze' ($common + @(
        'local:///opt/spark/work-dir/ingest_offline_bronze.py', '--input', $inputUri,
        '--run-id', $RunId, '--batch-files', [string]$FilesPerCommit,
        '--delete-prefix-after-commit', $cleanupUri))
    $null = Invoke-SparkPod 'transform' ($common + @(
        'local:///opt/spark/work-dir/transform_lakehouse.py', '--run-id', $RunId, '--layer', 'all'))
    Write-Host "Completed offline lakehouse run '$RunId' from $($files.Count) JSONL files."
    Write-Host "Temporary MinIO handoff was removed after Bronze commit: $cleanupUri"
    Write-Host 'Refresh EDA separately with spark/run-eda.ps1.'
}
finally {
    Remove-Item Env:MINIO_ACCESS_KEY,Env:MINIO_SECRET_KEY -ErrorAction SilentlyContinue
    Pop-Location
}

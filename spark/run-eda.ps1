[CmdletBinding()]
param(
    [string]$RunId = "eda-$(Get-Date -Format 'yyyyMMdd-HHmmss')",
    [string]$MinioBucket = 'big-data-capstone-lakehouse'
)

$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
Push-Location $repo
try {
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

    $nodeJson = & kubectl --context k3d-big-data-capstone get nodes -o json
    if ($LASTEXITCODE -ne 0) { throw 'Could not reach the project Kubernetes cluster.' }
    $nodes = ($nodeJson | ConvertFrom-Json).items
    if (-not $nodes -or @($nodes | Where-Object { $_.status.conditions | Where-Object { $_.type -eq 'Ready' -and $_.status -eq 'True' } }).Count -ne $nodes.Count) {
        throw 'All k3d-big-data-capstone nodes must be Ready before EDA starts.'
    }
    & kubectl --context k3d-big-data-capstone -n big-data-capstone get secret bronze-runtime *> $null
    if ($LASTEXITCODE -ne 0) { throw 'Kubernetes Secret bronze-runtime is missing.' }

    $pod = "lakehouse-eda-$((Get-Date).ToUniversalTime().ToString('MMddHHmmss'))"
    $podPath = Join-Path '.local' "$pod.yaml"
    $snapshotUri = "s3://$MinioBucket/warehouse/eda/lakehouse_snapshot.json"
    $sparkArgs = @(
        '--master','local[2]','--driver-class-path','/opt/spark/extra-jars/*',
        '--conf','spark.driver.memory=4g',
        '--conf','spark.driver.host=127.0.0.1','--conf','spark.driver.bindAddress=127.0.0.1',
        '--conf','spark.sql.shuffle.partitions=12','--conf','spark.default.parallelism=4',
        '--conf','spark.ui.enabled=false',
        'local:///opt/spark/work-dir/export_eda_snapshot.py','--run-id',$RunId,
        '--output-uri',$snapshotUri
    )
    $yamlArgs = ($sparkArgs | ForEach-Object { '        - ' + (ConvertTo-Json -InputObject $_ -Compress) }) -join "`n"
    $yaml = @"
apiVersion: v1
kind: Pod
metadata:
  name: $pod
  namespace: big-data-capstone
  labels:
    app: lakehouse-eda
spec:
  restartPolicy: Never
  containers:
    - name: spark
      image: big-data-capstone/spark-bronze:0.2.37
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
        - name: SPARK_LOCAL_MODE
          value: "true"
        - name: MINIO_USE_SSL
          value: "false"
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
      resources:
        requests:
          cpu: "1"
          memory: 2Gi
        limits:
          cpu: "2"
          memory: 6Gi
"@
    [System.IO.Directory]::CreateDirectory((Split-Path -Parent $podPath)) | Out-Null
    [System.IO.File]::WriteAllText($podPath, $yaml, [System.Text.UTF8Encoding]::new($false))
    & kubectl --context k3d-big-data-capstone apply -f $podPath | ForEach-Object { Write-Host $_ }
    if ($LASTEXITCODE -ne 0) { throw "Could not create EDA pod $pod." }
    Remove-Item -LiteralPath $podPath -Force -ErrorAction SilentlyContinue

    $phase = ''
    for ($i = 0; $i -lt 360; $i++) {
        $phase = & kubectl --context k3d-big-data-capstone -n big-data-capstone get pod $pod -o jsonpath='{.status.phase}' 2>$null
        if ($LASTEXITCODE -eq 0 -and $phase -in @('Succeeded','Failed')) { break }
        Start-Sleep -Seconds 3
    }
    if ($phase -ne 'Succeeded') {
        & kubectl --context k3d-big-data-capstone -n big-data-capstone describe pod $pod
        & kubectl --context k3d-big-data-capstone -n big-data-capstone logs pod/$pod --all-containers=true --tail=120
        throw "EDA Spark pod ended with phase '$phase'."
    }
    & kubectl --context k3d-big-data-capstone -n big-data-capstone logs pod/$pod --tail=160
    & kubectl --context k3d-big-data-capstone -n big-data-capstone delete pod $pod --wait=true | ForEach-Object { Write-Host $_ }
    if ($LASTEXITCODE -ne 0) { throw "Could not remove completed EDA pod $pod." }

    $python = (Resolve-Path 'data/offline_ocr/.venv/Scripts/python.exe').Path
    $snapshotPath = Join-Path $repo 'eda/data/lakehouse_snapshot.json'
    New-Item -ItemType Directory -Force -Path (Split-Path -Parent $snapshotPath) | Out-Null
    & $python spark/download_eda_snapshot.py --uri $snapshotUri --output $snapshotPath
    if ($LASTEXITCODE -ne 0) { throw 'Could not download the EDA snapshot from MinIO.' }
    & $python -c 'import pandas, matplotlib, seaborn' 2>$null
    if ($LASTEXITCODE -ne 0) {
        & $python -m pip install 'pandas<3,>=2.1' 'matplotlib<4,>=3.8' 'seaborn<1,>=0.13'
        if ($LASTEXITCODE -ne 0) { throw 'Could not install chart-generation dependencies.' }
    }
    & $python eda/refresh_charts.py --snapshot $snapshotPath --output-dir (Join-Path $repo 'eda/output')
    if ($LASTEXITCODE -ne 0) { throw 'Refreshing EDA charts failed.' }
    Write-Host "EDA refreshed from the lakehouse. Snapshot: $snapshotPath"
}
finally {
    Remove-Item Env:MINIO_ACCESS_KEY,Env:MINIO_SECRET_KEY -ErrorAction SilentlyContinue
    Pop-Location
}

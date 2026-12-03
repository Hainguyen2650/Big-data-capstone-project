[CmdletBinding()]
param([Parameter(Mandatory=$true)][string]$RunId)

$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
Push-Location $repo
try {
    $nodeJson = & kubectl --context k3d-big-data-capstone get nodes -o json
    if ($LASTEXITCODE -ne 0) { throw 'Could not reach the project Kubernetes cluster.' }
    $nodes = ($nodeJson | ConvertFrom-Json).items
    if (-not $nodes -or @($nodes | Where-Object { $_.status.conditions | Where-Object { $_.type -eq 'Ready' -and $_.status -eq 'True' } }).Count -ne $nodes.Count) {
        throw 'All k3d-big-data-capstone nodes must be Ready before Spark starts.'
    }
    & kubectl --context k3d-big-data-capstone -n big-data-capstone get secret bronze-runtime *> $null
    if ($LASTEXITCODE -ne 0) { throw 'Kubernetes Secret bronze-runtime is missing.' }

    $pod = "lakehouse-transform-$((Get-Date).ToUniversalTime().ToString('MMddHHmmss'))"
    $podPath = Join-Path '.local' "$pod.yaml"
    $sparkArgs = @(
        '--master','local[1]','--driver-class-path','/opt/spark/extra-jars/*',
        '--conf','spark.driver.memory=4g',
        '--conf','spark.driver.host=127.0.0.1','--conf','spark.driver.bindAddress=127.0.0.1',
        '--conf','spark.sql.shuffle.partitions=48','--conf','spark.default.parallelism=2',
        '--conf','spark.ui.enabled=false',
        'local:///opt/spark/work-dir/transform_lakehouse.py','--run-id',$RunId,'--layer','all'
    )
    $yamlArgs = ($sparkArgs | ForEach-Object { '        - ' + (ConvertTo-Json -InputObject $_ -Compress) }) -join "`n"
    $yaml = @"
apiVersion: v1
kind: Pod
metadata:
  name: $pod
  namespace: big-data-capstone
  labels:
    app: lakehouse-transform-manual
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
          value: big-data-capstone-lakehouse
        - name: MINIO_REGION
          value: us-east-1
        - name: AWS_REGION
          value: us-east-1
        - name: HOME
          value: /tmp/spark-home
        - name: TMPDIR
          value: /tmp/lakehouse-transform-tmp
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
      volumeMounts:
        - name: work
          mountPath: /tmp/lakehouse-transform-tmp
  volumes:
    - name: work
      emptyDir:
        sizeLimit: 2Gi
"@
    [System.IO.Directory]::CreateDirectory((Split-Path -Parent $podPath)) | Out-Null
    [System.IO.File]::WriteAllText($podPath, $yaml, [System.Text.UTF8Encoding]::new($false))
    & kubectl --context k3d-big-data-capstone apply -f $podPath | ForEach-Object { Write-Host $_ }
    if ($LASTEXITCODE -ne 0) { throw "Could not create transform pod $pod." }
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
        throw "Transform pod ended with phase '$phase'."
    }
    & kubectl --context k3d-big-data-capstone -n big-data-capstone logs pod/$pod --tail=160
    & kubectl --context k3d-big-data-capstone -n big-data-capstone delete pod $pod --wait=true | ForEach-Object { Write-Host $_ }
    if ($LASTEXITCODE -ne 0) { throw "Could not remove completed transform pod $pod." }
}
finally { Pop-Location }

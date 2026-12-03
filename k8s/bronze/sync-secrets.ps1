$ErrorActionPreference = 'Stop'

$context = 'k3d-big-data-capstone'
kubectl --context $context get nodes | Out-Null
if ($LASTEXITCODE -ne 0) { throw "Cannot reach the required Kubernetes context '$context'." }

$envValues = @{}
Get-Content 'airflow/.env' | ForEach-Object {
    if ($_ -match '^\s*([^#=\s]+)=(.*)$') {
        $envValues[$matches[1]] = $matches[2].Trim().Trim('"').Trim("'")
    }
}

foreach ($required in @('AIRFLOW_CONN_FINANCIAL_POSTGRES', 'MINIO_ACCESS_KEY', 'MINIO_SECRET_KEY', 'MINIO_ENDPOINT')) {
    if (-not $envValues.ContainsKey($required) -or [string]::IsNullOrWhiteSpace($envValues[$required])) {
        throw "Missing required setting '$required' in airflow/.env."
    }
}

$postgres = [Uri]$envValues['AIRFLOW_CONN_FINANCIAL_POSTGRES']
$credentials = $postgres.UserInfo.Split(':', 2)
if ($credentials.Count -ne 2) { throw 'Could not parse PostgreSQL user/password from the Airflow connection URL.' }
$minioUri = [Uri]$envValues['MINIO_ENDPOINT']
$sparkMinioUri = [System.UriBuilder]::new($minioUri)
$nodeHosts = (& kubectl --context $context -n kube-system get configmap coredns -o jsonpath='{.data.NodeHosts}').Trim()
$gatewayIp = $null
if ($LASTEXITCODE -eq 0) {
    foreach ($line in ($nodeHosts -split "`r?`n")) {
        if ($line -match '^\s*(?<ip>(?:\d{1,3}\.){3}\d{1,3})\s+host\.k3d\.internal\s*$') {
            $gatewayIp = $Matches['ip']
            break
        }
    }
}
if (-not $gatewayIp) {
    throw 'Could not resolve the project cluster host gateway from CoreDNS NodeHosts.'
}
$sparkMinioUri.Host = $gatewayIp
$sparkMinioEndpoint = $sparkMinioUri.Uri.AbsoluteUri.TrimEnd('/')
$nessieClusterIp = (& kubectl --context $context -n big-data-capstone get service nessie -o jsonpath='{.spec.clusterIP}').Trim()
if ($LASTEXITCODE -ne 0 -or $nessieClusterIp -notmatch '^(?:\d{1,3}\.){3}\d{1,3}$') {
    throw 'Could not resolve the Nessie service ClusterIP in big-data-capstone.'
}

$values = @{
    PG_HOST = $postgres.Host
    PG_PORT = $(if ($postgres.Port -gt 0) { [string]$postgres.Port } else { '5432' })
    PG_DATABASE = [Uri]::UnescapeDataString($postgres.AbsolutePath.TrimStart('/'))
    PG_USER = [Uri]::UnescapeDataString($credentials[0])
    PG_PASSWORD = [Uri]::UnescapeDataString($credentials[1])
    MINIO_ENDPOINT = $sparkMinioEndpoint
    NESSIE_URI = "http://${nessieClusterIp}:19120/api/v2"
    MINIO_ACCESS_KEY = $envValues['MINIO_ACCESS_KEY']
    MINIO_SECRET_KEY = $envValues['MINIO_SECRET_KEY']
    MINIO_REGION = $(if ($envValues.ContainsKey('MINIO_REGION')) { $envValues['MINIO_REGION'] } else { 'us-east-1' })
}

$arguments = @('--context', $context, 'create', 'secret', 'generic', 'bronze-runtime', '-n', 'big-data-capstone')
foreach ($entry in $values.GetEnumerator()) {
    $arguments += "--from-literal=$($entry.Key)=$($entry.Value)"
}
$arguments += @('--dry-run=client', '-o', 'yaml')
$secretYaml = & kubectl @arguments
if ($LASTEXITCODE -ne 0) { throw 'Failed to prepare the Kubernetes Bronze secret.' }
$secretYaml | kubectl --context $context apply -f -
if ($LASTEXITCODE -ne 0) { throw 'Failed to apply the Kubernetes Bronze secret.' }

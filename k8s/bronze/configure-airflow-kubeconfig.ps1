$ErrorActionPreference = 'Stop'
$context = 'k3d-big-data-capstone'
$namespace = 'big-data-capstone'
$secret = 'airflow-kubernetes-operator-token'

# Always pin operations to this project's cluster. Never use the current context.
kubectl --context $context get nodes | Out-Null
if ($LASTEXITCODE -ne 0) { throw "Cannot reach the required Kubernetes context '$context'." }
kubectl --context $context apply -f k8s/bronze/airflow-kpo-rbac.yaml | Out-Null
if ($LASTEXITCODE -ne 0) { throw 'Could not configure the namespaced Airflow Spark-submit role.' }

$apiServer = (& kubectl config view --context $context --minify -o jsonpath='{.clusters[0].cluster.server}').Trim()
if ($LASTEXITCODE -ne 0) { throw 'Could not read the project Kubernetes API endpoint.' }
$apiUri = [Uri]$apiServer
if ($apiUri.Scheme -ne 'https' -or $apiUri.Host -notin @('127.0.0.1', 'localhost')) {
    throw "Unexpected API endpoint for '$context'; refusing to generate the Airflow kubeconfig."
}
$portBinding = (& docker port k3d-big-data-capstone-serverlb 6443/tcp | Select-Object -First 1).Trim()
if ($LASTEXITCODE -ne 0 -or $portBinding -notmatch ':(\d+)$') {
    throw 'Could not find the published API port for the project k3d server load balancer.'
}
$hostPort = [int]$Matches[1]
if ($hostPort -ne $apiUri.Port) { throw 'The project k3d API port does not match its kubeconfig.' }

$token = ''
$caData = ''
for ($attempt = 0; $attempt -lt 30; $attempt++) {
    $token = (& kubectl --context $context -n $namespace get secret $secret -o jsonpath='{.data.token}' 2>$null).Trim()
    $caData = (& kubectl --context $context -n $namespace get secret $secret -o jsonpath='{.data.ca\.crt}' 2>$null).Trim()
    if ($token -and $caData) { break }
    Start-Sleep -Seconds 1
}
if (-not $token -or -not $caData) { throw 'Kubernetes has not populated the restricted Airflow service-account token yet.' }
$token = [System.Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($token))

$targetDirectory = Join-Path (Get-Location) '.local/airflow-kube'
New-Item -ItemType Directory -Force -Path $targetDirectory | Out-Null
$configPath = Join-Path $targetDirectory 'config'
$config = @"
apiVersion: v1
kind: Config
clusters:
- name: big-data-capstone
  cluster:
    server: https://host.docker.internal:$hostPort
    tls-server-name: 127.0.0.1
    certificate-authority-data: $caData
users:
- name: airflow-kubernetes-operator
  user:
    token: $token
contexts:
- name: k3d-big-data-capstone
  context:
    cluster: big-data-capstone
    user: airflow-kubernetes-operator
    namespace: $namespace
current-context: k3d-big-data-capstone
"@
[System.IO.File]::WriteAllText($configPath, $config, [System.Text.UTF8Encoding]::new($false))
$token = $null
$config = $null
Write-Output "Created a namespace-scoped Airflow kubeconfig at $configPath for context $context."

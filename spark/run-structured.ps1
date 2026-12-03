[CmdletBinding()]
param([string]$Python = 'python')
$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
Push-Location $repo
try {
    & $Python spark/prepare_workbooks.py
    if ($LASTEXITCODE -ne 0) { throw 'Workbook preparation failed.' }
    & docker run --rm --env-file airflow/.env -v "${repo}:/workspace:ro" --entrypoint python3 big-data-capstone/spark-bronze:0.2.37 /workspace/spark/upload_workbooks.py
    if ($LASTEXITCODE -ne 0) { throw 'Workbook upload failed.' }
    & kubectl --context k3d-big-data-capstone -n big-data-capstone create configmap structured-financial-loader --from-file=load_structured_financials.py=spark/load_structured_financials.py --dry-run=client -o yaml | & kubectl --context k3d-big-data-capstone apply -f -
    if ($LASTEXITCODE -ne 0) { throw 'Loader config creation failed.' }
    $existing = & kubectl --context k3d-big-data-capstone -n big-data-capstone get pod structured-financial-load-v1 -o jsonpath='{.status.phase}' 2>$null
    if ($existing -in @('Pending','Running')) { throw 'A structured load is already active; follow its logs.' }
    if ($existing) { & kubectl --context k3d-big-data-capstone -n big-data-capstone delete pod structured-financial-load-v1 --wait=true }
    & kubectl --context k3d-big-data-capstone apply -f k8s/structured/load.yaml
    if ($LASTEXITCODE -ne 0) { throw 'Could not start structured loader.' }
    Write-Host 'Loader started. Follow: kubectl --context k3d-big-data-capstone -n big-data-capstone logs -f structured-financial-load-v1'
}
finally { Pop-Location }

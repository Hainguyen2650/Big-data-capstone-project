$ErrorActionPreference = 'Stop'

$baseImage = 'big-data-capstone/spark-bronze:0.2.4'
$targetImage = 'big-data-capstone/spark-bronze:0.2.37'
docker image inspect $baseImage *> $null
if ($LASTEXITCODE -eq 0) {
    docker build --build-arg "SPARK_BASE_IMAGE=$baseImage" `
        -f spark/Dockerfile.update -t $targetImage spark
    if ($LASTEXITCODE -ne 0) { throw 'Could not build the updated Spark layer image.' }
    k3d image import $targetImage --cluster big-data-capstone
    if ($LASTEXITCODE -ne 0) { throw 'Could not import the Spark image into the project cluster.' }
    return
}

$bronzePaddleWheelCache = Join-Path $env:TEMP 'big-data-capstone-paddle'
New-Item -ItemType Directory -Force -Path $bronzePaddleWheelCache | Out-Null
$paddleWheel = Join-Path $bronzePaddleWheelCache 'paddlepaddle-2.6.2-cp38-cp38-linux_x86_64.whl'
if ((-not (Test-Path -LiteralPath $paddleWheel)) -or (Get-Item -LiteralPath $paddleWheel).Length -lt 100MB) {
    if (Test-Path -LiteralPath $paddleWheel) { Remove-Item -LiteralPath $paddleWheel -Force }
    curl.exe --fail --location --retry 3 --output $paddleWheel `
        'https://paddle-whl.cdn.bcebos.com/stable/cpu/paddlepaddle/paddlepaddle-2.6.2-cp38-cp38-linux_x86_64.whl'
    if ($LASTEXITCODE -ne 0) { throw 'Could not download the PaddlePaddle CPU wheel.' }
}

docker buildx build --load --build-context "paddle-cache=$bronzePaddleWheelCache" `
    -f spark/Dockerfile.bronze -t $targetImage spark
if ($LASTEXITCODE -ne 0) { throw 'Docker image build failed.' }

k3d image import $targetImage --cluster big-data-capstone
if ($LASTEXITCODE -ne 0) { throw 'Could not import the Spark Bronze image into the project cluster.' }

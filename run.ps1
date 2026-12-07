param(
    [Parameter(Mandatory = $true, Position = 0)]
    [string]$CsvPath
)

$env:JAVA_HOME = "C:\Program Files\Eclipse Adoptium\jdk-17.0.21.10002-hotspot"
$env:HADOOP_HOME = "C:\hadoop"
$env:PATH = "$env:JAVA_HOME\bin;$env:HADOOP_HOME\bin;$env:PATH"

Write-Host "Using Java at: $env:JAVA_HOME"
java -version

python benchmark_enem.py $CsvPath

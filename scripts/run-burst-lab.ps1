# 10k Burst Lab — fires traffic and watches autoscaling
param(
    [int]$Count = 10000
)

$BaseUrl = "http://localhost:8000"

Write-Host "=== Kafka Redis Flow: 10k Burst Lab ===" -ForegroundColor Cyan
Write-Host ""

Write-Host "1. Checking capacity (100 concurrent slots per pod)..." -ForegroundColor Yellow
try {
    $capacity = Invoke-RestMethod -Uri "$BaseUrl/capacity"
    $capacity | ConvertTo-Json
} catch {
    Write-Host "ERROR: Is docker compose running? Run: docker compose up -d --build" -ForegroundColor Red
    exit 1
}

Write-Host ""
Write-Host "2. Firing $Count transaction burst..." -ForegroundColor Yellow
$body = @{ count = $Count } | ConvertTo-Json
$result = Invoke-RestMethod -Method Post -Uri "$BaseUrl/load/burst" -ContentType "application/json" -Body $body
$result | ConvertTo-Json

Write-Host ""
Write-Host "3. Watch these NOW:" -ForegroundColor Green
Write-Host "   Grafana:     http://localhost:3000/d/kafka-redis-flow"
Write-Host "   Alerts:      http://localhost:9090/alerts"
Write-Host "   Alertmanager: http://localhost:9093"
Write-Host ""
Write-Host "4. Tail autoscaler (pods increasing):" -ForegroundColor Green
Write-Host "   docker compose logs -f autoscaler"
Write-Host ""
Write-Host "5. Tail on-call pages:" -ForegroundColor Green
Write-Host "   docker compose logs -f alert-receiver"
Write-Host ""
Write-Host "6. Manual scale if needed:" -ForegroundColor Green
Write-Host "   docker compose up -d --scale order-processor-worker=4"
Write-Host ""

for ($i = 1; $i -le 6; $i++) {
    Start-Sleep -Seconds 10
    try {
        $cap = Invoke-RestMethod -Uri "$BaseUrl/capacity"
        Write-Host ("[{0:HH:mm:ss}] in_flight={1}/{2} util={3}" -f (Get-Date), $cap.orders_in_flight, $cap.max_concurrent_orders, $cap.utilization_ratio)
    } catch {
        Write-Host "Waiting for API..."
    }
}

Write-Host ""
Write-Host "Lab running — keep watching Grafana lag panel until it drops." -ForegroundColor Cyan

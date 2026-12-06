# Run from the extracted project root in PowerShell.
$Root = (Get-Location).Path
$PyStock = Join-Path $Root ".venv-stock\Scripts\python.exe"
$PyNews = Join-Path $Root ".venv-news\Scripts\python.exe"
$PyDash = Join-Path $Root ".venv-dashboard\Scripts\streamlit.exe"
if (!(Test-Path $PyStock) -or !(Test-Path $PyNews) -or !(Test-Path $PyDash)) { throw "Create .venv-stock, .venv-news and .venv-dashboard first. See V6_RUNBOOK.md." }
Start-Process powershell -ArgumentList '-NoExit','-Command',"Set-Location '$Root'; python Market_ticker/silver/stock_silver.py"
Start-Sleep -Seconds 3
Start-Process powershell -ArgumentList '-NoExit','-Command',"Set-Location '$Root'; & '$PyStock' Market_ticker/stock_producer.py"
Start-Process powershell -ArgumentList '-NoExit','-Command',"Set-Location '$Root/news_bronze'; `$env:PYTHONPATH='$Root/news_bronze;$Root'; & '$PyNews' producers/news/news_producer.py"
Start-Process powershell -ArgumentList '-NoExit','-Command',"Set-Location '$Root'; `$env:PYTHONPATH='$Root;$Root/news_bronze'; & '$PyNews' news_bronze/spark_jobs/bronze_news_delta_sink.py"
Start-Process powershell -ArgumentList '-NoExit','-Command',"Set-Location '$Root'; `$env:PYTHONPATH='$Root;$Root/silver_news/src'; `$env:FINTEL_NEWS_BRONZE_FORMAT='delta'; & '$PyNews' silver_news/src/run_silver_pipeline.py"
Start-Process powershell -ArgumentList '-NoExit','-Command',"Set-Location '$Root'; & '$PyNews' main_v6.py"
Start-Process powershell -ArgumentList '-NoExit','-Command',"Set-Location '$Root'; & '$PyDash' run dashboard/app.py"
Write-Host 'Launched application terminals. Start Kafka and PostgreSQL separately before running this script.'

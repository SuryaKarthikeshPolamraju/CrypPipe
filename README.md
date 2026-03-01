# CrypPipe
This is pipeline which fetches the prices of few crypto currencies and pushes them into a PostgresDB

helm install airflow apache-airflow/airflow `
  --namespace airflow `
  --set dags.gitSync.enabled=true `
  --set dags.gitSync.repo=https://github.com/SuryaKarthikeshPolamraju/CrypPipe.git `
  --set dags.gitSync.branch=main `
  --set dags.gitSync.subPath=dags
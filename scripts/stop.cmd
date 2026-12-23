@echo off
rem Arrêt propre de CryptoPulse sous Windows (sans make) : à lancer avant d'éteindre le PC.
rem Chaque service dispose de son délai d'arrêt (stop_grace_period) : Kafka et PostgreSQL
rem ferment proprement et redémarrent sans phase de récupération (OPEN_QUESTIONS Q-36).
cd /d "%~dp0.."
docker compose --env-file .env --profile core --profile ml --profile orchestration --profile bi --profile gov --profile streaming stop

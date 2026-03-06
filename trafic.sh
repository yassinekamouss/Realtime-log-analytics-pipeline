#!/bin/bash

echo "📊 Début de la simulation sur http://localhost:3001"
echo "Chaque requête génère un log '{endpoint: \"/\"}' dans Kafka."
echo "------------------------------------------------------------"

for i in {1..1000}
do
    # Mesure du temps de réponse via curl et récupération du code HTTP
    # -w permet de formater la sortie
    RESPONSE=$(curl -s -o /dev/null -w "Code: %{http_code} | Temps: %{time_total}s" http://localhost:3001)

    # Affichage avec horodatage
    TIMESTAMP=$(date +"%H:%M:%S")
    echo "[$TIMESTAMP] Requête #$i => $RESPONSE"

    # Une petite pause pour que le graphique Grafana s'étale dans le temps
    # sans pause, les 1000 requêtes passent en 2 secondes (un seul pic)
    sleep 0.2
done

echo "------------------------------------------------------------"
echo "✅ Simulation terminée."
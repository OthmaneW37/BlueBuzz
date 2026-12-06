# Volet 1 : documentation (ingestion, lakehouse Bronze/Silver, qualité)

Documents rédigés pour être réutilisés dans le rapport. Les chiffres viennent de
mesures réelles faites sur la stack du dépôt (30/11 et 01/12/2026).

| Document | Contenu |
|---|---|
| [architecture.md](architecture.md) | schémas Mermaid des flux, composants, ports, arborescence du lakehouse |
| [choix_techniques.md](choix_techniques.md) | versions épinglées et compatibilités, garantie « exactement une fois » de Bronze, choix Silver, budget RAM |
| [ingestion.md](ingestion.md) | producteur Jetstream → Kafka : routage, curseur sans trou, fiabilité, métriques `/metrics` |
| [contrat_silver.md](contrat_silver.md) | **contrat d'interface** des tables Silver (schémas, clés, partitions, sémantique, jointure like → post) |
| [qualite.md](qualite.md) | règles Great Expectations, intégration en streaming et en batch, taux de rejet observés |
| [pseudonymisation.md](pseudonymisation.md) | HMAC-SHA256 des DID, propriétés, gestion de la clé, données non pseudonymisées |
| [kappa.md](kappa.md) | démonstration du rejeu Kafka après changement de logique, comparaison v1/v2, limites |
| [volumetrie.md](volumetrie.md) | débits, tailles de message, Go/jour, latence, volumes Silver |
| [exploitation.md](exploitation.md) | commandes (interface pour Airflow), redémarrages, incidents rencontrés |
| [jeu_de_donnees.md](jeu_de_donnees.md) | **jeu transmis aux volets 2 et 3** (export/import sans ingestion) : fenêtre, échantillonnage, limites, procédures |
| [schemas_observes.md](schemas_observes.md) | schémas réels déduits de l'échantillonnage des topics Kafka |
| `mesures/` | sorties brutes des mesures (JSON/Markdown) |

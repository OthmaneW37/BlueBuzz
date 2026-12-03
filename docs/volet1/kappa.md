# Volet 1 : démonstration Kappa (rejeu Kafka après changement de logique)

## Principe

Kafka (rétention 24 h depuis le 03/12, 168 h auparavant ; réglable par
`KAFKA_RETENTION_HOURS`) est le **journal de référence**. Pour changer la logique de
Silver, on ne modifie pas les tables existantes : on **rejoue le journal** avec la
nouvelle logique, vers de nouvelles tables, avec un nouveau checkpoint. On compare
ensuite, puis on bascule (ou non) les consommateurs.

- La logique est versionnée : `conf/silver_logic/v1.yaml` (référence) et `v2.yaml`
  (exemple de changement). Le code est le même (`bluebuzz/silver/`) ; seule la
  configuration change.
- `v2` introduit **deux changements** :
  1. une règle de qualité plus stricte : `createdAt ≥ event_ts − 24 h`
     (`created_at_not_backdated`), qui rejette les enregistrements antidatés
     (imports d'archives) ;
  2. un filtrage par langue : seuls les posts `en`, `fr` et `ja` sont gardés. Les posts
     filtrés ne sont pas des erreurs : ils sont comptés, pas mis en quarantaine.
- Les sorties v2 sont isolées : `silver_v2.*`, `quarantine_v2.*`, `quality_v2.*` sous
  `/lakehouse/v2/…`, et le checkpoint `/lakehouse/checkpoints/replay_v2_<horodatage>`.
  **Les tables v1 ne sont pas touchées.**

## Commandes

```bash
# rejeu borné (démonstration) : fenêtre [from, until[ en horodatage Kafka
docker compose exec spark-master bin/job replay --version v2 \
    --from 2026-11-30T17:00:00Z --until 2026-11-30T18:00:00Z
# rejeu « jusqu'à maintenant » en flux (availableNow), ou en continu
docker compose exec spark-master bin/job replay --version v2 --from earliest
docker compose exec spark-master bin/job replay --version v2 --from 2026-12-01T00:00:00Z --continuous
# comparaison
docker compose exec spark-master bin/job compare --a v1 --b v2
```

- Le mode **flux** (`--from` seul) relit Kafka avec `startingTimestamp` (ou
  `startingOffsets=earliest`) dans une requête Structured Streaming, avec la même
  chaîne que le job Silver : dédoublonnage avec watermark, `foreachBatch`, GX,
  quarantaine.
- Le mode **fenêtre bornée** (`--until`) lit Kafka en batch (`startingTimestamp` /
  `endingTimestamp`), dédoublonne sur toute la fenêtre, puis traite des tranches de
  10 min avec le **même** processeur de lot que le job Silver.

## Résultat mesuré (01/12/2026)

Fenêtre rejouée : 30/11/2026, 17:00 → 18:00 UTC (horodatage Kafka). C'est une heure de
flux en direct, avec un retard du producteur d'environ 2 s.

| Mesure | Valeur |
|---|---|
| Messages Kafka dans la fenêtre | 1 540 952 |
| Événements uniques après dédoublonnage | 1 535 624 (5 328 doublons Jetstream écartés) |
| Durée du rejeu (lecture Kafka + Silver v2 + GX + quarantaine) | **936 s** (≈ 15,6 min) |
| Débit | **1 640 évt/s**, soit ≈ 4,3 fois le débit réel du réseau (≈ 380-430 évt/s) |
| Ressources | pipeline v1 en pause ; 1 exécuteur de 1,5 Go, 4 cœurs ; driver de 1 Go |

Comparaison v1 / v2 sur la fenêtre commune d'événements
(`docs/volet1/mesures/kappa_compare_v1_v2_20261201T1012.md`) :

| Entité | Silver v1 | Silver v2 | Quarantaine v1 | Quarantaine v2 | Rejet v1 | Rejet v2 | Seulement v1 | Seulement v2 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| posts | 175 114 | 125 953 | 294 | 389 | 0,168 % | 0,308 % | 49 161 | 0 |
| likes | 1 010 961 | 1 010 916 | 1 393 | 1 438 | 0,138 % | 0,142 % | 45 | 0 |
| reposts | 160 583 | 160 568 | 218 | 233 | 0,136 % | 0,145 % | 15 | 0 |
| follows | 114 119 | 114 116 | 198 | 201 | 0,173 % | 0,176 % | 3 | 0 |
| deletes | 72 740 | 72 740 | 0 | 0 | 0 % | 0 % | 0 | 0 |

Pourquoi des lignes v1 manquent en v2 (calculé par jointure avec la quarantaine v2) :

- posts : **49 066 filtrés** par la langue ; **105** antidatés (`created_at_not_backdated`) ;
- likes : 45 antidatés ; reposts : 15 ; follows : 3.

Il y a un écart résiduel de 10 posts : 49 161 « seulement en v1 » contre 49 066 + 105
expliqués. Il vient de la jointure clé ↔ quarantaine (un même `(did, rkey)` peut avoir
plusieurs lignes, par exemple création et mise à jour). Il n'a pas été analysé plus
finement. Aucun enregistrement n'est présent **seulement** en v2 : v2 est un
sous-ensemble strict de v1, comme attendu pour des règles uniquement plus restrictives.

Lecture : 28 % des posts de l'heure (49 066 / 175 114) ne sont ni en anglais, ni en
français, ni en japonais. Les enregistrements antidatés de plus de 24 h sont rares
(≈ 0,01 % des posts, ≈ 0,004 % des likes).

## Limites

- **Fenêtre = rétention Kafka (24 h en mode académique).** Au-delà, les messages ont
  disparu de Kafka et le rejeu Kappa est impossible. Bronze les contient encore : un
  retraitement depuis Bronze reste possible (`bin/job backfill`), mais ce n'est plus du
  Kappa « pur ». Un consommateur arrêté plus longtemps que la rétention perd des
  données (Bronze échoue alors visiblement, grâce à `failOnDataLoss=true`). La démo
  ci-dessus a été faite le 01/12 avec 168 h de rétention.
- **Rejeu en flux et watermark** : le mode flux (`--from` seul) relit Kafka avec un
  arriéré, comme un rattrapage. Jusqu'au 03/12, le watermark du dédoublonnage portait
  sur l'heure d'événement et pouvait écarter des lignes valides dans ce cas (incident
  du 03/12, `exploitation.md`). Il porte maintenant sur `bronze_ts`. Le mode fenêtre
  bornée, utilisé pour la démo, dédoublonne en batch et n'était pas concerné.
- **Durée** : à 1 640 évt/s sur ce portable, rejouer 7 jours (≈ 35 M évt/jour, voir
  `volumetrie.md`) prendrait 245 M / 1 640 ≈ 41,5 h, soit environ 1,7 jour, à condition
  de suspendre le pipeline v1. La durée est proportionnelle au volume rejoué. Sur un
  cluster, elle diminue en ajoutant des exécuteurs (le dédoublonnage et les écritures
  se parallélisent par partition).
- **Espace disque** : un rejeu complet duplique Silver (tables v2 de même ordre de
  grandeur que v1, moins ce qui est filtré). Le stockage Kafka lui-même ne change pas
  (≈ 3,1 fois de compression zstd, soit ≈ 7 Go/jour ; voir `volumetrie.md`). Prévoir l'espace des deux
  versions pendant la comparaison, puis supprimer l'ancienne après bascule (`DROP` +
  `VACUUM`, volet 3).
- **Ressources partagées** : sur une seule machine, le rejeu concurrence le pipeline en
  continu. Pour la démonstration, le pipeline v1 a été mis en pause
  (`bin/stream stop pipeline`) puis relancé. Il a repris à son checkpoint, sans perte :
  Kafka a tout gardé entre-temps.
- **Pseudonymisation** : le rejeu utilise la même clé HMAC. Une rotation de clé
  imposerait de rejouer **toutes** les tables dépendantes (Silver et Gold).
- **Effets de bord temporels** : le dédoublonnage par watermark (15 min) n'écarte pas
  un doublon qui arriverait plus tard. Jetstream ne produit des doublons qu'aux
  reconnexions (quelques secondes).

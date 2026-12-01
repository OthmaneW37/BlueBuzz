# Comparaison v1 / v2

Fenêtre commune (event_ts) : 2026-11-30 17:00:40.919845 → 2026-11-30 17:59:58.052930

| Entité | Silver v1 | Silver v2 | Quarantaine v1 | Quarantaine v2 | Rejet v1 | Rejet v2 | Seulement v1 | Seulement v2 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| posts | 175,114 | 125,953 | 294 | 389 | 0.168% | 0.308% | 49,161 | 0 |
| likes | 1,010,961 | 1,010,916 | 1,393 | 1,438 | 0.138% | 0.142% | 45 | 0 |
| reposts | 160,583 | 160,568 | 218 | 233 | 0.136% | 0.145% | 15 | 0 |
| follows | 114,119 | 114,116 | 198 | 201 | 0.173% | 0.176% | 3 | 0 |
| deletes | 72,740 | 72,740 | 0 | 0 | 0.000% | 0.000% | 0 | 0 |

## Pourquoi des lignes v1 manquent dans v2

- posts : created_at_not_backdated → 105
- posts : filtré par la logique (non mis en quarantaine) → 49,066
- likes : created_at_not_backdated → 45
- reposts : created_at_not_backdated → 15
- follows : created_at_not_backdated → 3

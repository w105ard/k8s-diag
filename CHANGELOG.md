# Changelog

Все значимые изменения в этом проекте документируются в этом файле.
Формат основан на [Keep a Changelog](https://keepachangelog.com/ru/1.1.0/),
проект придерживается [Semantic Versioning](https://semver.org/lang/ru/).

## [1.0] — 2026-12-16

### Added
- Первая публичная версия.
- Универсальные K8s-проверки: узлы, поды, логи, события, PVC, Service/Endpoints, Job'ы, PDB, Security Context, RBAC, Ingress, cert-manager, Cross-references.
- EVO-специфичные проверки: Release Info (сверка RELEASE_TAG с реальным образом), NATS (endpoints, JetStream, Leafnodes, mTLS), PostgreSQL, ClickHouse, Prometheus TSDB, Vector scrape targets.
- Экспертные эвристики: FailedMount → orphaned workload, StatefulSet + PVC Node Affinity + Insufficient cpu, Vector OOM + Loki 400, NATS Leafnode Stale, max_payload exceeded, host-port conflict, 403-spam, ClickHouse TTL bug.
- etcd: автодетект Single-Node vs HA без ложных тревог.
- Бюджет времени (`SCRIPT_TIMEOUT` + `SOFT_DEADLINE_RESERVE`), graceful-завершение по SIGTERM с частичным SUMMARY.

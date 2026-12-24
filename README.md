# k8s-diag.sh

**Версия:** 1.0 (2026-12-16)

Первичная read-only диагностика Kubernetes-кластера с элементами экспертной системы. **Оптимизирован для кластеров с платформой EVO (R-Vision)**, но содержит набор универсальных проверок, полезных для любого Kubernetes-кластера.

Скрипт за 2–5 минут собирает всё, что нужно дежурному для первичного разбора, и автоматически выявляет паттерны сбоев (элементы экспертной системы): состояние узлов, проблемы с подами, ошибки в логах, Warning-события, resources vs limits vs usage, PVC, Service/Endpoints, Job'ы, PDB, security context, RBAC-права, Ingress, orphaned-ресурсы. По флагам — проверки PostgreSQL/NATS/ClickHouse/Prometheus. В конце печатает **SUMMARY** с топом проблем по приоритету.

Скрипт ничего не меняет в кластере: ни `apply`, ни `delete`, ни `restart`. Перезапуск нездоровых подов и remediation намеренно не реализованы.

---

## Область применения

Скрипт состоит из двух слоёв проверок:

### Универсальные проверки (работают на любом K8s-кластере)
- Состояние узлов (Ready, pressure, taints)
- Поды (фазы, рестарты, OOMKilled, CrashLoopBackOff, Evicted, ImagePullBackOff)
- Warning-события
- Resources vs limits vs usage
- PVC (Bound, orphaned, fill level)
- Service/Endpoints
- Job'ы, PDB, ResourceQuota, LimitRange
- Security Context (privileged, hostNetwork, runAsRoot)
- RBAC (проверка прав системных SA)
- Ingress, cert-manager Certificates
- Cross-references (orphaned PVC ↔ empty Services)

### EVO-специфичные проверки (требуют платформу R-Vision EVO)
- **Release Info:** парсинг `evo.*-release-info` ConfigMap, сверка с реальными тегами образов
- **NATS:** проверка endpoints, ресурсов, JetStream (стримы, KV, consumers), Leafnodes
- **Vector:** детектор проблем с Loki (`max_structured_metadata_size`), scrape targets
- **Context:** `SPACE_ID`, `max_file_store`, mTLS leaf-nodes
- **etcd:** автодетект Single-Node vs HA, проверка порта 2379 на «желаемых» нодах
- **PostgreSQL/ClickHouse:** автодетект подов и проверка доступности
- **Prometheus TSDB:** cardinality, blocks, retention, out-of-order samples

> **Примечание:** EVO-специфичные проверки корректно пропускаются, если в namespace не обнаружены признаки платформы EVO (ConfigMap `space-controller-extravars`, `evo.*-release-info` и т.д.). Скрипт не падает и не выдаёт ложных ошибок.

---

## Что делает

1) **Умные проверки (Эвристики):**
    - **RBAC:** Проверяет наличие критичных прав (`nodes`, `nodes/proxy`) для системных SA (`space-controller`, `vector-daemon`), чтобы отловить циклы рестартов из-за `403 Forbidden`.
    - **Логи:** Автоматически детектит баг ClickHouse TTL (`Code 62`), спам `403` ошибок, подсказки про `ImagePullBackOff` / `DeadlineExceeded` в Job'ах, NATS Leafnode Stale Connection, превышение `max_payload`, конфликты host-портов.
    - **FailedMount:** Определяет осиротевшие workload'ы по отсутствующим ConfigMap/Secret и даёт подсказку.
    - **StatefulSet + PVC Node Affinity:** При `Insufficient cpu` у StatefulSet-подов выводит конкретные шаги решения.
    - **Endpoints:** Отличает реально сломанные сервисы от «осиротевших» (orphaned), которые безопасно удалить.
    - **Ресурсы:** Подсвечивает критические пережоры CPU (>1000m) без лимитов (риск Node Starvation), валидирует `requests ≤ limits`.
2) **Метаданные релиза:** Версии модулей платформы, способ установки (installer / CI), сверка `RELEASE_TAG` из ConfigMap с реальным тегом образа в поде (подсветка расхождений).
3) **Контекст namespace:** SPACE_ID, NATS `max_file_store`, `max_payload`, проверка mTLS leaf-nodes.
4) **etcd:** Автодетект Single-Node vs HA, проверка порта 2379 на «желаемых» нодах (без ложных тревог на не настроенных нодах).
5) **NATS JetStream:** Пороги по стримам/KV, сверка стримов из логов подов с фактическим списком, проверка consumers, NATS_HOST mismatch для vector-aggregator.
6) **Vector scrape targets:** Проверка, что scrape targets в ConfigMap'ах ссылаются на существующие Services.
7) **Prometheus TSDB:** Cardinality, blocks_loaded, retention, out-of-order samples, top-5 метрик.
8) **Cross-references:** Совпадение UUID в orphaned PVC и пустом Service — доказательство «остатков удалённого workload».
9) **Бюджет времени:** Тяжёлые проверки пропускаются, если остаток `SCRIPT_TIMEOUT` < `SOFT_DEADLINE_RESERVE`.
10) **Узлы.** Ready, Memory/Disk/PID pressure, **taints** (`NoSchedule`/`NoExecute` выводятся как info), **NetworkUnavailable** (уходит в SUMMARY).
11) **Поды.** Фазы, restarts, CrashLoopBackOff, OOMKilled, Evicted, ImagePullBackOff, CreateContainerConfigError. Для подов в фазах Pending/Failed выводится **age**, а для Failed — также `lastTerm` (reason/exitCode последнего terminated-контейнера) и **owner** (`Job/...`/`CronJob/...`). Failed-поды попадают в SUMMARY отдельной строкой; упавшие поды от Job/CronJob — дополнительно отдельной строкой.
  В секции OOMKilled каждая строка помечена `[reason=OOMKilled|Error|...]`: exit=137 бывает не только от OOM, но и от generic SIGKILL (probe fail, external kill) — теперь это видно сразу.
12) **Warning-события.** Последние 20 с сортировкой по времени. Если Warning-событий нет, но в namespace есть нездоровые поды — выводится предупреждение «events may have expired (TTL 1h)».
13) **Ресурсы.** requests/limits vs фактическое потребление; отдельно — контейнеры без limits и «high consumers». Валидация `requests ≤ limits` — ошибки в манифесте уходят в SUMMARY.
14) **Логи.** Поиск типовых ошибок во всех подах, **включая Ready** (часто бывает: под зелёный, а внутри сыпется). Для рестартовавших — `--previous`. Группировка уникальных ошибок по частоте, top-N.
15) **PVC.** Bound, orphaned (кандидат на чистку), fill level через kubelet metrics или `df -h` (для `local-path`).
16) **Конфиги.** Orphaned ConfigMap/Secret и referenced-but-empty.
17) **Service/Endpoints.** Service с selector, но без endpoints.
18) **Job'ы.** Failed с conditions.
19) **PDB.** Блокирующие drain и недобор desiredHealthy.
20) **ResourceQuota / LimitRange.** Утилизация квот и наличие LimitRange в NS.
21) **Security Context.** privileged, hostNetwork/PID/IPC, runAsRoot.
22) **Ingress.** Backend без endpoints.
23) **cert-manager Certificates.** Ready и срок действия.
24) **SUMMARY.** Топ проблем по приоритету critical → warning → info.

### Опциональные проверки (по флагам)

| Флаг                 | Что проверяет                                                                                                                                          |
| -------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `--check-db`         | PostgreSQL: `pg_isready` + таблицы из `DB_CHECKS`. Ошибки классифицируются: `db not present` (info, не в SUMMARY), `relation missing` (warning), прочее (critical). |
| `--check-nats`       | NATS: порты + JetStream-лимиты + Leafnodes + Vector scrape targets.                                                                                    |
| `--check-ch`         | ClickHouse: HTTP `/ping` и native TCP.                                                                                                                 |
| `--check-prometheus` | Prometheus TSDB snapshot через API (cardinality, blocks, retention, out-of-order samples).                                                             |
| `--check-pvc-fill`   | Fill level PVC через `df -h` в подах. Медленно (~30 сек). Работает для `local-path`, где `kubelet_volume_stats_*` недоступны.                          |
| `--full`             | Все опциональные проверки (= `--check-db --check-nats --check-ch --check-pvc-fill --check-prometheus`).                                                |

### Секции отчёта

Навигация по выводу во время инцидента:

| Секция                  | На что смотреть                                                                            |
| ----------------------- | ------------------------------------------------------------------------------------------ |
| `RELEASE INFO`          | Что и как развёрнуто (версии модулей)                                                      |
| `CONTEXT`               | SPACE_ID, `max_file_store`                                                                 |
| `NODES`                 | Готовность, pressure, taints, NetworkUnavailable, утилизация                               |
| `PODS`                  | Рестарты, OOM, CrashLoop, Evicted, Image errors; для Pending/Failed — age, lastTerm, owner |
| `JOBS`                  | Failed jobs с conditions                                                                   |
| `PDB`                   | Блокирующие drain                                                                          |
| `QUOTA`                 | ResourceQuota, LimitRange                                                                  |
| `SECURITY`              | privileged, hostNetwork, runAsRoot                                                         |
| `RBAC`                  | Проверка прав системных SA (nodes, nodes/proxy)                                            |
| `RESOURCES`             | req/lim/usage, missing limits, high consumers                                              |
| `ERROR LOGS`            | Ошибки в логах (включая Ready), сгруппированные                                            |
| `WARNING EVENTS`        | Последние 20 warning-событий                                                               |
| `PVC`                   | Bound, orphaned, fill level                                                                |
| `ORPHANED CM/SECRET`    | Никем не используемые                                                                      |
| `EMPTY CM/SECRET`       | Используемые, но пустые                                                                    |
| `SERVICES/ENDPOINTS`    | Svc без endpoints                                                                          |
| `INGRESS`               | Backend без endpoints                                                                      |
| `CERTIFICATES`          | cert-manager: Ready, срок действия                                                         |
| `CROSS-REFERENCES`      | UUID-совпадения                                                                            |
| `POSTGRESQL`            | `pg_isready` + таблицы (по `--check-db`)                                                   |
| `PROMETHEUS TSDB`       | Cardinality, blocks, retention (по `--check-prometheus`)                                   |
| `NATS`                  | Порты + JetStream (по `--check-nats`); сверка streams из логов подов с фактическими        |
| `NATS LEAFNODES`        | Leafnode-соединения, stale-детект, проверка remotes в nats-bridge                          |
| `VECTOR SCRAPE TARGETS` | Сверка scrape-targets в ConfigMap'ах vector с фактическим списком Services                 |
| `CLICKHOUSE`            | HTTP + TCP (по `--check-ch`)                                                               |
| `SUMMARY`               | Топ проблем по приоритету                                                                  |

---

## Требования

### Обязательные
- bash 4.4+
- kubectl с доступом к API кластера
- jq
- timeout из coreutils

### Опциональные
- metrics-server — для `kubectl top` и usage в RESOURCES
- cert-manager CRD — для секции CERTIFICATES
- evoctl (`/opt/r-vision/common/bin/evoctl` или через ENV `EVOCTL_BIN`) — для получения release info (только для EVO)
- nats-box pod — для проверок NATS JetStream и Leafnodes (только для EVO)

### Для платформы EVO (R-Vision)
Скрипт автоматически определяет наличие EVO-компонентов по ConfigMap'ам (`space-controller-extravars`, `evo.*-release-info`) и включает соответствующие проверки. Если EVO не установлен — EVO-специфичные секции пропускаются.

Скрипт проверяет наличие `kubectl`/`jq`, наличие kubeconfig и доступ к API перед запуском.

---

## Быстрый старт

```bash
chmod +x k8s-diag.sh

# Базовая диагностика (универсальные проверки + автодетект EVO)
./k8s-diag.sh -n develop

# Полная диагностика с EVO-специфичными проверками (включая Prometheus TSDB)
./k8s-diag.sh -n stabilization --full

# Только универсальные проверки (без EVO-специфики, даже если EVO установлен)
./k8s-diag.sh -n default

# С увеличенным таймаутом (дефолт 600 сек, при --full авто-бамп до 900)
SCRIPT_TIMEOUT=1200 ./k8s-diag.sh -n prod --full

# Сохранить отчёт
./k8s-diag.sh -n qa --full > diag-$(date +%F-%H%M).log
```

Если `kubeconfig` не найден, скрипт выведет подсказку и завершится с
кодом 1, не пытаясь лезть в API:

```
kubeconfig not found: KUBECONFIG is unset and /home/user/.kube/config does not exist
  hint: export KUBECONFIG=/path/to/config (e.g. /root/.kube/config)
        or run as the user that owns the kubeconfig
```

---

## Пример вывода

`./k8s-diag.sh -n stabilization --full` — вывод сокращён (`...`), данные анонимизированы.
Строки с пометкой `← расхождение` в терминале подсвечены жёлтым: `RELEASE_TAG` из ConfigMap ≠ `RUNNING TAG` образа в поде.

```bash
================== K8S DIAGNOSTIC ==================
Namespace: stabilization
Time:      2026-12-16 14:30:15
====================================================

--- RELEASE INFO ---
  Product:              R-Vision EVO Platform (from evo.bi)
  Version:              3.4.0 (2026-11-13 05:30:46)
  Interface:            https://platform.k8s.company.local

  MODULE        | VERSION | COMMIT   | INSTALL DATE        | RUNNING TAG
————————————————|—————————|——————————|—————————————————————|————————————
  evo.bi        | 3.4.0   | 1d7b2fd0 | 2026-10-29 11:57:42 | 3.4.0-release-3-4-1d7b2fd0
  evo.cms       | 3.4.0   | 1d7b2fd0 | 2026-10-29 12:03:55 | 3.4.0-release-3-4-1d7b2fd0
  evo.core      | 3.4.0   | e5f6a7b8 | 2026-10-29 11:40:43 | v3.3.2-rc.13   ← расхождение
  evo.docs      | 3.4.0   | 1d7b2fd0 | 2026-10-29 11:41:03 | 3.4.0-release-3-4-1d7b2fd0
  evo.ep        | 3.4.0   | 7e5e2f5d | 2026-10-29 11:46:24 | 3.4.0-release-3-4-7e5e2f5d
  evo.infra     | 3.4.0   | 1dfbb07e | 2026-10-29 11:36:51 | -
  evo.playbooks | 3.4.0   | 1d7b2fd0 | 2026-10-29 12:01:21 | 3.4.0-release-3-4-1d7b2fd0
  evo.scanner   | 3.4.0   | ad23ba4a | 2026-10-29 12:10:43 | 3.4.0-release-3-4-ad23ba4a
  evo.space     | 3.4.0   | eb306ca4 | 2026-10-29 11:44:17 | 3.4.0-release-3-4-eb306ca4
  evo.streams   | 2.7.1   | 0d938530 | 2026-11-13 05:31:29 | 2.5.2-release-3-1-next-0d938530   ← расхождение

--- CONTEXT ---
  SPACE_ID:             space-main-stabilization

  max_file_store:
    nats-main-config    60Gi
    nats-space-config   30Gi
    nats-bridge-config  10Gi

  max_payload:
    nats-bridge-config  4 MB (4194304 bytes)
    nats-main-config    4 MB (4194304 bytes)
    nats-space-config   4 MB (4194304 bytes)

══════════════════════ NODES ══════════════════════

  ✔ Ready: 9 / 9

  NAME                             ROLE               CPU             MEMORY
  platform-release-master01        control-plane      1341m (39%)     6822Mi (61%)
  platform-release-monitoring01    monitoring         1931m (26%)     8750Mi (57%)
  platform-release-worker01        worker             1857m (25%)     11153Mi (48%)
  platform-release-worker06        worker             7906m (106%)    19448Mi (84%)
  ...

  TAINTS (only nodes with taints):
  platform-release-master01      node-role.kubernetes.io/control-plane:NoSchedule
  platform-release-monitoring01  role=monitoring:NoSchedule

═════════════ EXTERNAL INFRASTRUCTURE ═════════════

  etcd cluster:
    ℹ members joined:  1 (Single-Node, other nodes are not configured)
    ✔ endpoint health: OK

    ✔ etcd1                          10.0.10.11    member, co-located @ master01

  Databases:
    ℹ platform-release-db01          10.0.10.21    postgresql
    ℹ platform-release-clickhouse01  10.0.10.22    clickhouse

  Satellites:
    ℹ platform-release-satellite01   10.0.10.31    k0s

--- PODS ---
  Total app pods        129
  Running               129
  Total restarts        51
  Top restart           wl.ae86a58b-...-scn-dc-scann...7/ae86a58b-...-scn-dc-scanner (18, ~3/day, last 2h ago)

  Pods not in Running/Succeeded:
  ✖ evo.core.mf-password-policy-migrations-tn57l phase=Failed  age=3d  reason=Error  lastTerm=Error/exit=1 owner=Job/evo.core.mf-password-policy-migrations
  ✖ evo.space.space-create-69524                 phase=Failed  age=3d  reason=Error  lastTerm=Error/exit=1 owner=Job/evo.space.space-create
  ✖ evo.space.space-create-gtgql                 phase=Failed  age=3d  reason=Error  lastTerm=Error/exit=1 owner=Job/evo.space.space-create

  Containers with concerning restarts:
  ⚠ evo.space.space-controller-797468d978-f2ntj/space-controller  restarts=6   lastReason=OOMKilled  exit=137  state=running  ~1/day, last 1m ago
  ℹ nats-space-surveyor-596cfd68b-fzzz4/nats-surveyor  restarts=2   lastReason=Error  exit=1  ~0/day, last 7d ago (historical)
  ℹ vector-daemon-5hmm2/vector-daemon  restarts=2   lastReason=OOMKilled  exit=137  ~0/day, last 2d ago (historical)
  ⚠ wl.70abbaf3-...-scn-dc-scann...8/70abbaf3-...-scn-dc-scanner  restarts=4   lastReason=Error  exit=1  state=running  ~51/day, last 1h ago
  ⚠ wl.70abbaf3-...-scn-disco...7/70abbaf3-...-scn-discovery  restarts=3   lastReason=Error  exit=1  state=running  ~38/day, last 1h ago
  ⚠ wl.70abbaf3-...-scn-web-scann...7/70abbaf3-...-scn-web-scanner  restarts=4   lastReason=Error  exit=1  state=running  ~51/day, last 1h ago
  ⚠ wl.ae86a58b-...-scn-dc-scann...7/ae86a58b-...-scn-dc-scanner  restarts=18  lastReason=Error  exit=1  state=running  ~3/day, last 2h ago
  ⚠ wl.cf38fb1d-...-scn-dc-scann...b/cf38fb1d-...-scn-dc-scanner  restarts=10  lastReason=Error  exit=1  state=running  ~5/day, last 21h ago
  ℹ 2 container(s) with single restart (< 2) suppressed

  OOMKilled / SIGKILL exit=137 (requests / limits):
    ✖ clickhouse-shard0-0/evo-clickhouse1  [reason=OOMKilled]
        cpu:  req=250m     lim=-
        mem:  req=896Mi    lim=2048Mi
    ✖ evo.space.space-controller-797468d978-f2ntj/space-controller  [reason=OOMKilled]
        cpu:  req=0        lim=-
        mem:  req=192Mi    lim=4096Mi
    ✖ r-space.vector-aggregator-6c99859655-67bn7/vector-aggregator  [reason=OOMKilled]
        cpu:  req=0        lim=1
        mem:  req=224Mi    lim=1536Mi
    ✖ vector-daemon-5hmm2/vector-daemon  [reason=OOMKilled]
        cpu:  req=0        lim=-
        mem:  req=96Mi     lim=1024Mi

--- JOBS ---
  Total                 126
  Succeeded             126
  Failed                0

--- POD DISRUPTION BUDGETS ---
  ✔ dkron                          constraint=1               healthy=1 allowed=1
  ✔ nats-main                      constraint=1               healthy=1 allowed=1
  ✔ postgresql                     constraint=1               healthy=1 allowed=1
  ...

--- RESOURCE QUOTA / LIMIT RANGE ---
  ResourceQuota: (none)
  LimitRange:    (none)

--- SECURITY CONTEXT ---
  ⚠ 118 container(s) may run as root (raise SECURITY_FULL=1 to list)

--- RBAC (Critical Cluster Roles) ---
  ✖ SA vector-daemon missing RBAC: get nodes/proxy

--- RESOURCES (requests / limits / usage) ---
  POD/CONTAINER                                                req_cpu lim_cpu use_cpu CPU% req_mem lim_mem use_mem MEM%
  minio-7df6884d65-l9pjt/minio                                    100m       -    154m    -   192Mi   500Mi   477Mi   95
  evo.space.space-controller-797468d978-f2ntj/space-controller       0       -   1212m    -   192Mi  4096Mi   991Mi   24
  nats-main-0/nats                                                500m       4    405m   10  1024Mi  8192Mi  2312Mi   28
  postgresql-0/postgresql                                         250m       -     63m    -  1024Mi  3072Mi   858Mi   27
  postgres-exporter-8f897f99-jmlbb/postgres-exporter                 -       -      1m    -       -       -    19Mi    -
  ...

  Containers without any resources (scheduling may fail):
  ⚠ postgres-exporter-8f897f99-jmlbb/postgres-exporter — полностью без resources

  Containers without limits: 94 (raise --resources-full to see the list)

  High consumers without limits (CPU >= 500m or MEM >= 500Mi):
  ⚠ evo.space.space-controller-797468d978-f2ntj/space-controller use_cpu=1212m  use_mem=991Mi    (no_lim_cpu)

--- ERROR LOGS (since 6h, tail 200) ---
  [current] nats-bridge-0/nats
    1× Error trying to connect as leafnode to remote server "nats-space:7422" (attempt 1): dial tcp 10.244.2.18:7422: connect: connection refused
  [current] wl.ae86a58b-...-scn-db-conne...p/ae86a58b-...-scn-db-connector
    46× nats: error: nats: no servers available for connection
    1× nats: error: read tcp 10.244.3.41:60544->10.244.2.18:4222: i/o timeout
  [current] vector-daemon-5hmm2/vector-daemon
    4× [ERROR] | HTTP request processing error. | "Timeout error: request exceeded 10s"
  [previous] wl.70abbaf3-...-scn-dc-scann...8
    1× [ERROR] | CONNECTION_REFUSED | {"trace":"NatsError: CONNECTION_REFUSED\n    at NatsError.errorForCode (/app/node_modules/nats/lib/nats-base-client/core.js:143:16)...
  ...

--- WARNING EVENTS (last 20) ---
  2026-12-16T11:24:07Z   2    nats-space-0                                NodeNotReady  Node is not ready
  2026-12-16T11:24:44Z   5    evo.space.space-manager-85b545755-542d4     Unhealthy     Liveness probe failed: timeout: failed to connect service "10.244.3.52:50051" within 5s: context deadline exceeded
  2026-12-16T11:24:50Z   14   evo.space.space-controller-797468d978-f2ntj Unhealthy     Liveness probe failed: timeout: failed to connect service "10.244.3.47:50051" within 5s: context deadline exceeded
  ...

--- PVC ---
  data-clickhouse-shard0-0     Bound      pvc-8f3a1c2e-9d4b-4a67-b1e5-2c8f0a3d6e94   30Gi  local-path
  data-postgresql-0            Bound      pvc-2b7e9d04-5f1a-4c3e-8d92-7a6b5c4d3e2f   8Gi   local-path
  nats-main-js-nats-main-0     Bound      pvc-5c1f8a6b-3e2d-4b9a-a7c1-9f8e7d6c5b4a   60Gi  local-path
  ...
  ℹ gateway-storage-6e2f1a90-3c4b-4d5e-9f8a-7b6c5d4e3f21 — not referenced by any pod (orphaned or StatefulSet scaled to zero?)
  ...

  Fill level (kubelet_volume_stats, via API proxy):
    (kubelet_volume_stats_* not exported — StorageClass does not support NodeGetVolumeStats, e.g. local-path)

  Fill level (df -h inside pods, --check-pvc-fill):
    data-postgresql-0    postgresql-0    59%    /bitnami/postgresql

--- ORPHANED CONFIGMAP / SECRET ---
  ℹ configmap/minio — not referenced (orphaned?)
  ✔ no orphaned Secrets

--- EMPTY CONFIGMAPS / SECRETS (referenced but empty) ---
  ✔ no empty referenced ConfigMaps/Secrets

--- SERVICES / ENDPOINTS ---
  ℹ 76 orphaned Service(s) (no matching workload, safe to delete):
      wl-2b7e9f04-6a1c-4d8e-b3f5-9e0a1c2d3e4f-col-m
      wl-6e2f1a90-3c4b-4d5e-9f8a-7b6c5d4e3f21-gateway
      ... and 74 more

--- INGRESS ---
  ✔ platform.k8s.company.local /api/evo/ep/bff(/|$)(.*)                  → evo-ep-bff:50050
  ✔ platform.k8s.company.local /api/evo/scanner/test-playground(/|$)(.*) → evo-scanner-test-playground:50050

--- CERTIFICATES (cert-manager) ---
  (cert-manager CRD not found, skipping)

--- CROSS-REFERENCES ---
  ℹ 4 UUID(s) match between orphaned PVCs and empty Services (leftovers of removed workloads):
    6e2f1a90-3c4b-4d5e-9f8a-7b6c5d4e3f21
        pvc: gateway-storage-6e2f1a90-3c4b-4d5e-9f8a-7b6c5d4e3f21
        svc: wl-6e2f1a90-3c4b-4d5e-9f8a-7b6c5d4e3f21-gateway
        svc: wl-6e2f1a90-3c4b-4d5e-9f8a-7b6c5d4e3f21-gateway-ports-local
    ...

--- POSTGRESQL ---
  ✔ pg_isready = OK
  ✔ evo_core_access.user rows=128
  ✔ evo_core_access.agents rows=12
  ✔ evo_core_notifications.user_notifications rows=342
  ✔ evo_streams_expertise_client.tactic rows=27

--- NATS ---
  ⓘ auto-detected: nats-main-0 (NATS_POD was 'nats-0')
  ✔ endpoints svc/nats-main = 10.244.1.15 (K8s видит под как Ready)
  ℹ monitoring :8222 /varz — skipped (image без wget/curl/nc — distroless)

--- NATS LEAFNODES ---
  ✔ nats-main: 1 leafnode connection(s), all healthy
  ✔ nats-space: 1 leafnode connection(s), all healthy
  ✔ nats-bridge: 0 leafnode connection(s), all healthy

--- NATS JETSTREAM ---
  [nats-main]
    Top 5 streams (by size):
      r-space-telemetry                    msgs=4812350   size=4.4 GiB   ⚠ [large size]
      events-scanner-scanner-input-events  msgs=22473     size=120 MiB
      r-space-broadcast-commands-output    msgs=51979     size=100 MiB
      ...
    Streams limits: Max Allocated: 10 GB    Used: 4.6 GB   (max_file_store: 60 GB) — 16%
    ✔ all KV buckets within thresholds
  [nats-space]
    Top 5 streams (by size):
      r-space-broadcast-commands-output    msgs=59085     size=100 MiB
      r-space-commands-output              msgs=9082      size=25 MiB
      ...
    Streams limits: Max Allocated: 6 GB     Used: 228 MB   (max_file_store: 30 GB) — 20%
    ✔ all KV buckets within thresholds

--- CLICKHOUSE ---
  ⓘ auto-detected: clickhouse-shard0-0 (CLICKHOUSE_POD was 'clickhouse-0')
  ✔ endpoints svc/clickhouse = 10.244.2.30 (K8s видит под как Ready)
  ✔ HTTP :8123 /ping = OK
  ℹ TCP :9000 (native) — skipped (image без bash/nc — distroless)

--- SUMMARY ---
  ✖ 3 pod(s) in Failed phase
  ✖ 6 container(s) with recent restarts (of 8 total)
  ✖ CRITICAL: 1 container(s) without limits. Some use >1000m CPU (risk of node starvation)
  ✖ OOMKilled: 4 container(s)
  ✖ RBAC: SA vector-daemon cannot: get nodes/proxy
  ✖ top restart offender: wl.ae86a58b-...-scn-dc-scann...7 (18 restarts)
  ⚠ 1 container(s) at >= 95% of limit — CPU/mem throttling may cause probe timeouts, exit=137: minio-7df6884d65-l9pjt/minio(-/95%mem)
  ⚠ 20 recent warning event(s)
  ⚠ 28 pod(s) with errors in logs
  ⚠ 3 failed pod(s) owned by Job/CronJob
  ⚠ 94 container(s) without limits
  ⚠ JetStream overflow: nats-main/r-space-telemetry (4.4 GiB)
  ⚠ orphaned ConfigMap/Secret: 1
  ⚠ orphaned PVC: 4
  ⚠ orphaned PVC ↔ svc without endpoints matched by UUID: 4 UUID(s)
  ⚠ orphaned Service(s) (no matching workload): 76
  ⚠ security issues detected in 1 category(ies)
  ℹ etcd: Single-Node, other nodes are not configured

--- DONE ---
  Finished at 14:33:42 (elapsed 3m27s)
```

> **Примечания:** `JOBS Failed 0` при failed-подах Job — нормально: job завершился успешно с повторной попытки, а failed-под от первой попытки остался в namespace.

---

## Параметры

| Флаг                 | Описание                                                                                                                      |
| -------------------- | ----------------------------------------------------------------------------------------------------------------------------- |
| `-n, --namespace NS` | Namespace для анализа. По умолчанию — из `kubectl config view --minify`, иначе `default`.                                     |
| `--check-db`         | PostgreSQL: `pg_isready` + `SELECT COUNT(*)` по таблицам из `DB_CHECKS`.                                                      |
| `--check-nats`       | NATS: порты + JetStream лимиты + Leafnodes + Vector scrape targets.                                                           |
| `--check-ch`         | ClickHouse: HTTP `/ping` и native TCP.                                                                                        |
| `--check-prometheus` | Prometheus TSDB snapshot (API).                                                                                               |
| `--check-pvc-fill`   | Fill level PVC через `df -h` в подах. Медленно (~30 сек). Работает для `local-path`, где `kubelet_volume_stats_*` недоступны. |
| `--full`             | Все проверки: `--check-db --check-nats --check-ch --check-pvc-fill --check-prometheus`.                                       |
| `--jobs-full`        | Показать все Job'ы, а не только failed.                                                                                       |
| `--resources-full`   | Показать все строки в RESOURCES, включая Succeeded-поды.                                                                      |
| `-h, --help`         | Справка.                                                                                                                      |

`--full` не включает `--jobs-full`/`--resources-full`. Это намеренно:
`--full` = «все проверки, компактный вывод»,
`--jobs-full`/`--resources-full` = «verbose».
Если нужны оба — задать явно или сделать алиас
`alias diag-verbose='k8s-diag.sh --full --jobs-full --resources-full'`.

---

## Коды возврата

| Код | Значение                                                                     |
| --- | ---------------------------------------------------------------------------- |
| 0   | Диагностика выполнена (наличие проблем не влияет на код).                    |
| 1   | Не найдены kubectl/jq, kubeconfig или API недоступен.                        |
| 2   | Ошибка в аргументах.                                                         |
| 3   | Namespace не найден.                                                         |
| 124 | Прервано по `SCRIPT_TIMEOUT`. Печатается частичный SUMMARY и причина обрыва. |

> **Важно:** Скрипт **никогда не завершается с кодом ошибки** из-за отсутствия EVO-компонентов. Если в namespace нет платформы EVO — EVO-специфичные секции просто выводятся как `(not an EVO namespace, skip)` или `(no NATS config found)`.

Переменные окружения:

| Переменная                   | Значение по умолчанию             | Описание                                                               |
| ---------------------------- | --------------------------------- | ---------------------------------------------------------------------- |
| `SCRIPT_TIMEOUT`             | 600 (900 при `--full`)            | Максимальное время выполнения (сек). 0 — без лимита.                   |
| `SOFT_DEADLINE_RESERVE`      | 45                                | Запас секунд на graceful-завершение.                                   |
| `LOG_PARALLEL`               | 8                                 | Одновременных `kubectl logs` (1 — последовательно).                    |
| `NATS_FALLBACK_STREAM_LIMIT` | 10                                | Стримов в fallback-цикле `nats stream info`.                           |
| `NATS_CRITICAL_STREAMS`      | `r-space-telemetry`               | Список критичных стримов для проверки consumers.                       |
| `SECURITY_FULL`              | 0                                 | 1 = показать полный список контейнеров, запущенных от root.            |
| `SUMMARY_MAX`                | 20                                | Максимум строк в SUMMARY.                                              |
| `EVOCTL_BIN`                 | `/opt/r-vision/common/bin/evoctl` | Путь к утилите evoctl.                                                 |
| `LOG_SINCE`                  | `6h`                              | Окно свежести логов (`kubectl logs --since`).                          |
| `LOG_TAIL`                   | 200                               | Сколько хвостовых строк лога брать на контейнер.                       |
| `LOG_MAX_UNIQUE`             | 5                                 | Сколько уникальных сообщений печатать на под (0 — без ограничения).    |
| `RESOURCE_CRIT_PCT`          | 95                                | Доля limit (%), выше которой строка подсвечивается красным.            |
| `RESOURCE_WARN_PCT`          | 85                                | Доля limit (%), выше которой строка подсвечивается жёлтым.             |
| `HIGH_CONSUMER_CPU_MILLI`    | 500                               | Порог CPU без limit для High consumers.                                |
| `HIGH_CONSUMER_MEM_MI`       | 500                               | Порог памяти без limit для High consumers.                             |
| `RESTART_RECENT_HOURS`       | 24                                | Окно свежести рестартов (часы).                                        |
| `RESTARTS_CRIT_TOTAL`        | 100                               | Суммарный restartCount для critical в SUMMARY.                         |
| `RESTARTS_WARN_TOTAL`        | 10                                | Суммарный restartCount для жёлтой подсветки.                           |
| `CONCERNING_RESTARTS_MIN`    | 2                                 | Минимальное число рестартов для секции «concerning restarts».          |
| `EVENTS_UNHEALTHY_RESTARTS`  | 3                                 | Минимум рестартов для «unhealthy» в контексте check_events.            |
| `EVICTED_GROUP_THRESHOLD`    | 3                                 | Сколько Evicted-подов с одинаковой причиной сворачивать в одну строку. |
| `RATE_MIN_AGE_SEC`           | 600                               | Минимальный возраст пода (сек) для расчёта restart rate.               |
| `NATS_STREAM_FULL_PCT`       | 90                                | Порог переполнения стрима (%).                                         |
| `NATS_KV_MAX_MB`             | 512                               | Порог размера KV-бакета (MiB).                                         |
| `NATS_KV_MAX_VALS`           | 100000                            | Порог числа значений в KV-бакете.                                      |
| `NATS_STREAM_MAX_MB`         | 1024                              | Порог размера stream (MiB).                                            |
| `NATS_STREAM_MAX_MSGS`       | 1000000                           | Порог числа сообщений в stream.                                        |
| `NATS_RECOMMENDED_CPU`       | 2                                 | Рекомендуемый CPU для NATS (cores).                                    |
| `NATS_RECOMMENDED_MEM_MI`    | 8192                              | Рекомендуемая память для NATS (MiB).                                   |
| `PVC_FILL_SKIP_PATTERN`      | regex                             | Regex имён подов, исключаемых из df -h проверки.                       |
| `RESOURCES_SKIP_PATTERN`     | regex                             | Regex контейнеров, исключаемых из Missing resources.                   |
| `RESTART_SKIP_PATTERN`       | regex                             | Regex контейнеров, исключаемых из concerning/benign restart-check.     |
| `EMPTY_SKIP_PATTERN`         | regex                             | Regex CM/Secret, заведомо пустых by-design.                            |
| `ORPHAN_SKIP_PATTERN`        | regex                             | Regex служебных CM/Secret (release-info, extravars).                   |
| `ERROR_EXCLUDE`              | regex                             | Regex исключений из ERROR_PATTERN.                                     |
| `ERROR_PATTERN`              | regex                             | Regex потенциальных ошибок.                                            |
| `LOG_SEVERITY_MIN_LEVEL`     | 40                                | Минимальный числовой уровень JSON-лога (40=WARN, 50=ERROR).            |
| `DIAG_TITLE`                 | `K8S DIAGNOSTIC`                  | Заголовок отчёта.                                                      |
| `DIAG_HEADER_PAD`            | 18                                | Отступ в заголовке.                                                    |
| `API_TIMEOUT`                | 5                                 | Таймаут проверки API (сек).                                            |
| `EXEC_TIMEOUT`               | 10                                | Таймаут kubectl exec/logs (сек).                                       |
| `EVOCTL_TIMEOUT`             | 15                                | Таймаут evoctl instance info (сек).                                    |
| `METRICS_TIMEOUT`            | 3                                 | Таймаут kubectl get --raw .../proxy/metrics (сек).                     |
| `POSTGRES_POD`               | `postgresql-0`                    | Исходное имя пода PG.                                                  |
| `POSTGRES_CONTAINER`         | `postgresql`                      | Имя контейнера внутри пода PG.                                         |
| `POSTGRES_USER`              | `postgres`                        | ОС/PG-пользователь для psql и pg_isready.                              |
| `NATS_POD`                   | `nats-0`                          | Исходное имя пода NATS.                                                |
| `NATS_CLIENT_PORT`           | 4222                              | Порт клиентского соединения NATS.                                      |
| `NATS_HTTP_PORT`             | 8222                              | Порт monitoring-эндпоинта /varz.                                       |
| `CLICKHOUSE_POD`             | `clickhouse-0`                    | Исходное имя пода ClickHouse.                                          |
| `CLICKHOUSE_HTTP_PORT`       | 8123                              | Порт HTTP-интерфейса ClickHouse.                                       |
| `CLICKHOUSE_TCP_PORT`        | 9000                              | Порт нативного TCP-протокола ClickHouse.                               |
| `PROMETHEUS_POD`             | (пусто)                           | Имя пода Prometheus.                                                   |
| `PROMETHEUS_PORT`            | 9090                              | Порт Prometheus.                                                       |
| `DB_CHECKS`                  | массив                            | Список проверок в формате "database:table[,table...]".                 |

---

## Статус проекта

Неофициальный независимый инструмент, разработанный в личных целях.
Проект не аффилирован с R-Vision, не одобрен им и не является частью продукта EVO.
R-Vision и EVO — товарные знаки их правообладателей; названия используются только для описания совместимости.

## Troubleshooting

См. [Troubleshooting.md](Troubleshooting.md) — типовые проблемы и решения.

## Лицензия

MIT License. См. файл [LICENSE](LICENSE).

## Дисклеймер

Скрипт предназначен для использования в образовательных и диагностических целях.
Авторы не несут ответственности за любые последствия использования скрипта.
Используйте на свой страх и риск.

#!/bin/bash
# =============================================================================
# K8s Diagnostic
# =============================================================================
# Версия: 1.0 (2026-12-16)
#
# Назначение:
#   первичная read-only диагностика Kubernetes-кластера с элементами
#   экспертной системы (автоматическое выявление корневых причин сбоев).
#
# Что делает:
#   За 2-5 минут собирает всё для первичного разбора: узлы, поды, логи,
#   Warning-события, resources vs limits vs usage, PVC, Service/Endpoints,
#   Job'ы, PDB, security context, Ingress, orphaned-ресурсы. По флагам —
#   проверки PostgreSQL/NATS/ClickHouse/Prometheus. В конце печатает SUMMARY 
#   с топом проблем по приоритету.
#   Скрипт read-only: ничего не меняет в кластере.
#
# Быстрый старт:
#   ./k8s-diag.sh -n <ns>                   # базовая диагностика
#   ./k8s-diag.sh -n <ns> --full            # + БД/очереди/PVC-fill
#   ./k8s-diag.sh -n <ns> --jobs-full       # все Job'ы (не только failed)
#   ./k8s-diag.sh -n <ns> --resources-full  # полный RESOURCES (+ Succeeded)
#
# Коды возврата:
#   0 — диагностика выполнена;
#   1 — не найдены утилиты или API недоступен;
#   2 — ошибка в аргументах;
#   3 — namespace не найден;
# 124 — скрипт прерван по таймауту (SCRIPT_TIMEOUT).
#
# Зависимости: bash 4.4+, kubectl, jq, timeout; metrics-server (опц.)
# =============================================================================

set -uo pipefail

# ================================== CONFIG ===================================

# --- Run flags ---
# Запускать проверки ClickHouse
CHECK_CH=0
# Запускать проверки PostgreSQL
CHECK_DB=0
# Запускать проверки NATS и JetStream
CHECK_NATS=0
# Показывать все Job'ы, а не только упавшие
JOBS_FULL=0
# Целевой namespace; пустой — брать из контекста kubectl, иначе "default"
NS=""
# Учитывать Succeeded-поды в таблице resources
RESOURCES_FULL=0
# Показывать полный список контейнеров, запущенных от root (по умолчанию — только счётчик)
SECURITY_FULL="${SECURITY_FULL:-0}"

# --- Summary ---
# Service с selector, но без endpoints
declare -a NO_ENDPOINT_SVCS=()
# PVC, на которые не ссылается ни один под
declare -a ORPHAN_PVC_NAMES=()
# Накопленные проблемы в формате "<уровень>\t<текст>"
declare -a SUMMARY_ISSUES=()
# Максимум строк в SUMMARY; переопределяется через ENV
SUMMARY_MAX="${SUMMARY_MAX:-20}"

# --- External etcd ---
# Формат каждой записи: "<name>\t<ip>\t<peer_url>"
declare -a ETCD_NODES=()
# Признаки (0/1) для вывода в NODES
ETCD_CLUSTER_FOUND=0
ETCD_HEALTH_OK=0
# 0 = member list недоступен (нет etcdctl и curl упал) → статус "configured"
ETCDCTL_AVAILABLE=0

# --- External Infra (PostgreSQL, ClickHouse, k0s, etc) ---
# Формат каждой записи: "<name>\t<ip>\t<role>"
declare -a EXTERNAL_INFRA_NODES=()

# --- Release info ---
# Путь к evoctl; проверяется на исполняемость, переопределяется через ENV
EVOCTL_BIN="${EVOCTL_BIN:-/opt/r-vision/common/bin/evoctl}"
# Текущие версии модулей из CM evo.*-release-info
declare -A CURRENT_MODULES=()
# Флаг: 1 = namespace похож на EVO (есть evo.*-release-info, space-controller-extravars и т.п.)
IS_EVO_NS=0

# --- PostgreSQL ---
# Список проверок в формате "database:table[,table...]"
DB_CHECKS=(
    "evo_core_access:user,agents"
    "evo_core_notifications:user_notifications"
    "evo_streams_expertise_client:tactic"
)
# Исходное имя пода PG; при отсутствии автодетект перезапишет его
POSTGRES_POD="${POSTGRES_POD:-postgresql-0}"
# Имя контейнера внутри пода PG (чтобы не попасть в ephemeral debug-контейнеры)
POSTGRES_CONTAINER="${POSTGRES_CONTAINER:-postgresql}"
# ОС/PG-пользователь для psql и pg_isready
POSTGRES_USER="${POSTGRES_USER:-postgres}"

# --- NATS ---
# Порт клиентского соединения, используется для проверки доступности
NATS_CLIENT_PORT="${NATS_CLIENT_PORT:-4222}"
# Порт monitoring-эндпоинта /varz
NATS_HTTP_PORT="${NATS_HTTP_PORT:-8222}"
# Рекомендуемые минимальные ресурсы для продакшн JetStream (из документации NATS)
NATS_RECOMMENDED_CPU="${NATS_RECOMMENDED_CPU:-2}"
NATS_RECOMMENDED_MEM_MI="${NATS_RECOMMENDED_MEM_MI:-8192}"
# Порог (в процентах), при котором стрим считается переполненным (для проверки max_bytes)
NATS_STREAM_FULL_PCT="${NATS_STREAM_FULL_PCT:-90}"
# Порог размера KV-бакета в MiB, выше которого — warning
NATS_KV_MAX_MB="${NATS_KV_MAX_MB:-512}"
# Порог числа значений в KV-бакете, выше которого — warning
NATS_KV_MAX_VALS="${NATS_KV_MAX_VALS:-100000}"
# Исходное имя пода NATS; при отсутствии автодетект перезапишет его
NATS_POD="${NATS_POD:-nats-0}"
# Порог размера stream в MiB, выше которого — warning
NATS_STREAM_MAX_MB="${NATS_STREAM_MAX_MB:-1024}"
# Порог числа сообщений в stream, выше которого — warning
NATS_STREAM_MAX_MSGS="${NATS_STREAM_MAX_MSGS:-1000000}"
# Сколько стримов максимум опрашивать в fallback-цикле `nats stream info`
# (когда `nats stream report -j` недоступен). Каждый вызов — до 10с.
NATS_FALLBACK_STREAM_LIMIT="${NATS_FALLBACK_STREAM_LIMIT:-10}"

# --- ClickHouse ---
# Исходное имя пода ClickHouse; при отсутствии автодетект перезапишет его
CLICKHOUSE_POD="${CLICKHOUSE_POD:-clickhouse-0}"
# Порт HTTP-интерфейса
CLICKHOUSE_HTTP_PORT="${CLICKHOUSE_HTTP_PORT:-8123}"
# Порт нативного TCP-протокола
CLICKHOUSE_TCP_PORT="${CLICKHOUSE_TCP_PORT:-9000}"

# --- Prometheus ---
CHECK_PROMETHEUS=0
PROMETHEUS_POD="${PROMETHEUS_POD:-}"
PROMETHEUS_PORT="${PROMETHEUS_PORT:-9090}"

# --- Logging ---
# Regex исключений из ERROR_PATTERN: healthcheck, ORM-запросы, Vector-retries, статика
ERROR_EXCLUDE='Reconciler error|context canceled|context deadline exceeded|Healthcheck failed|health check failed|Readiness probe failed|Liveness probe failed|All classes found using provided glob pattern|Building exception lists|Exception lists are built successfully|Failed to load partitions info|Failed to load cgroups[^|]*|Could not read cgroup data file|GlobalExceptionsConfig|GlobalExceptionsModule|GlobalExceptionsFilter|Initializing configuration section instance|Setting log level|"context":"TypeOrm","message":"query|vector::sinks::util::retries|vector_common::internal_event::service|vector_common::internal_event::component_events_dropped|Events dropped intentional|Retries exhausted|Retrying after error|failed with error client error|parse error \(invalid HTTP version|received, frame: GoAway|GET /favicon.ico|open\(\) \"/usr/share/nginx/html/(favicon\.ico|android-chrome-[^"]+\.png|apple-touch-icon[^"]*\.png)\"|\[DBG\]|\[INF\]|\[TRC\]|Client parser ERROR|HTTP keep alive is not possible|too old resource version|nats_jetstream.*vector::sources::rv_nats_j|pg_stat_statements.*does not exist|metrics-server pod metrics unavailable|HTTP error response|Watcher Stream received an error|^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+ - .* "GET .*" 2[0-9]{2}'
# Regex потенциальных ошибок, матчится без учёта регистра
ERROR_PATTERN='error|exception|fatal|panic|traceback|failed'
# Сколько уникальных сообщений печатать на под; 0 — без ограничения
LOG_MAX_UNIQUE="${LOG_MAX_UNIQUE:-5}"
# Минимальный числовой уровень JSON-лога: 40=WARN, 50=ERROR, 60=FATAL
LOG_SEVERITY_MIN_LEVEL="${LOG_SEVERITY_MIN_LEVEL:-40}"
# Окно свежести логов (kubectl logs --since); 0 / пусто — без ограничения
LOG_SINCE="${LOG_SINCE:-6h}"
# Сколько хвостовых строк лога брать на контейнер за один вызов
LOG_TAIL="${LOG_TAIL:-200}"
# Максимум одновременных kubectl logs в check_logs (шторм форков и запросов к API на 130+ подах сам по себе съедает минуты). 1 — последовательно.
LOG_PARALLEL="${LOG_PARALLEL:-8}"
# Имена NATS-стримов, на которые ругались поды («Stream not found: X»)
declare -a MISSING_NATS_STREAMS=()

# --- PVC fill level ---
# Проверять заполнение PVC через df -h в подах, монтирующих PVC.
CHECK_PVC_FILL=0
# Regex имён подов, исключаемых из df -h проверки (миграции, init, джобы).
PVC_FILL_SKIP_PATTERN="${PVC_FILL_SKIP_PATTERN:-^(.*-migrations?|.*-db-create|.*-init|.*-register|.*-postinstall|.*-seeder)$}"

# --- Resources ---
# Порог CPU без limit (в миллиCPU), при котором под попадает в High consumers
HIGH_CONSUMER_CPU_MILLI="${HIGH_CONSUMER_CPU_MILLI:-500}"
# Порог памяти без limit (в MiB), при котором под попадает в High consumers
HIGH_CONSUMER_MEM_MI="${HIGH_CONSUMER_MEM_MI:-500}"
# Доля limit (%), выше которой строка подсвечивается красным
RESOURCE_CRIT_PCT="${RESOURCE_CRIT_PCT:-95}"
# Доля limit (%), выше которой строка подсвечивается жёлтым
RESOURCE_WARN_PCT="${RESOURCE_WARN_PCT:-85}"
# Regex имён контейнеров-служб/одноразовых джоб, исключаемых из Missing resources
RESOURCES_SKIP_PATTERN="${RESOURCES_SKIP_PATTERN:-^(reloader|prom-exporter|nats-box|istio-proxy|linkerd-proxy|config-reloader|.*-migrations?|.*-db-create|.*-init|.*-register.*|.*-piles?ts?|.*-seeder|.*-postinstall|.*-patch|.*-create|.*-add-.*|.*-replicas|.*-executor-rs|.*-editor-rs|.*-cleanup.*)$}"
# Regex имён контейнеров, исключаемых из concerning/benign restart-check
RESTART_SKIP_PATTERN="${RESTART_SKIP_PATTERN:-$RESOURCES_SKIP_PATTERN}"

# --- Orphaned / empty ---
# Regex имён Secret/CM, заведомо пустых by-design; исключаются из Empty checks
EMPTY_SKIP_PATTERN="${EMPTY_SKIP_PATTERN:-^(dkron-envs|.*-empty-placeholder)$}"
# Regex служебных CM/Secret (release-info, extravars и т.п.)
ORPHAN_SKIP_PATTERN="${ORPHAN_SKIP_PATTERN:-^(.*-release-info|.*-extravars|.*-extrasecrets|.*-release-notes|.*-helm-release-info|platform-release-info|.*\.global)$}"

# --- Thresholds ---
# Минимальное число рестартов контейнера для секции «concerning restarts»
CONCERNING_RESTARTS_MIN="${CONCERNING_RESTARTS_MIN:-2}"
# Минимум рестартов, при котором под считается unhealthy в контексте check_events
EVENTS_UNHEALTHY_RESTARTS="${EVENTS_UNHEALTHY_RESTARTS:-3}"
# Сколько Evicted-подов с одинаковой причиной сворачивать в одну строку
EVICTED_GROUP_THRESHOLD="${EVICTED_GROUP_THRESHOLD:-3}"
# Минимальный возраст пода (сек), после которого считается restart rate
RATE_MIN_AGE_SEC="${RATE_MIN_AGE_SEC:-600}"
# Окно свежести рестартов (часы): рестарты старше этого порога не идут в SUMMARY как critical, а выводятся как "(historical)" в info-формате
RESTART_RECENT_HOURS="${RESTART_RECENT_HOURS:-24}"
# Суммарный restartCount, при котором проблема уходит в SUMMARY как critical
RESTARTS_CRIT_TOTAL="${RESTARTS_CRIT_TOTAL:-100}"
# Суммарный restartCount, при котором значение подсвечивается жёлтым
RESTARTS_WARN_TOTAL="${RESTARTS_WARN_TOTAL:-10}"

# --- Kubectl cache ---
# Кэш JSON-вывода kubectl get
# Ключ: "<scope>:<resource>:<namespace>"
declare -A _K8S_CACHE=()

# --- Script timeout ---
# Признак: SCRIPT_TIMEOUT задан пользователем явно (нужен для авто-бампа на --full)
_SCRIPT_TIMEOUT_ENV_SET=0
[[ -n "${SCRIPT_TIMEOUT:-}" ]] && _SCRIPT_TIMEOUT_ENV_SET=1
# Максимальное время выполнения скрипта (сек). 0 — без ограничения
SCRIPT_TIMEOUT="${SCRIPT_TIMEOUT:-600}"
# Запас (сек) до SCRIPT_TIMEOUT: тяжёлые опциональные проверки не запускаются,
# если осталось меньше SOFT_DEADLINE_RESERVE секунд (успеваем напечатать SUMMARY)
SOFT_DEADLINE_RESERVE="${SOFT_DEADLINE_RESERVE:-45}"

# --- Timeouts ---
# Таймаут для проверки доступности API (сек)
API_TIMEOUT="${API_TIMEOUT:-5}"
# Таймаут для kubectl exec/logs (сек)
EXEC_TIMEOUT="${EXEC_TIMEOUT:-10}"
# Таймаут для evoctl instance info (сек)
EVOCTL_TIMEOUT="${EVOCTL_TIMEOUT:-15}"
# Таймаут для kubectl get --raw .../proxy/metrics (сек)
METRICS_TIMEOUT="${METRICS_TIMEOUT:-3}"

# --- Temp files ---
# Директория для временных файлов логов
_TMP_DIR=""
trap _cleanup_tmp EXIT
# INT/TERM роутим через exit, чтобы _cleanup_tmp гарантированно отработал ДО удаления TMP_DIR
trap 'exit 130' INT
# TERM (его шлёт timeout по SCRIPT_TIMEOUT) — печатаем частичный SUMMARY, а не умираем молча
trap _on_term TERM

# --- Output ---
# Заголовок отчета печатается в рамке из '='
DIAG_TITLE="${DIAG_TITLE:-K8S DIAGNOSTIC}"
DIAG_HEADER_PAD="${DIAG_HEADER_PAD:-18}"

# Глобальная переменная для хранения времени начала секции
_SEC_START=0

# ================================== COLORS ===================================

# В не-TTY (файл, CI, перенаправление) цвет отключается
if [[ -t 1 ]]; then
    RED=$'\033[0;31m'; YEL=$'\033[0;33m'; GRN=$'\033[0;32m'
    CYN=$'\033[0;36m'; BLD=$'\033[1m'; NC=$'\033[0m'
else
    RED=; YEL=; GRN=; CYN=; BLD=; NC=
fi

# =============================== JQ SNIPPETS =================================
# Единый источник правды для частых jq-выражений
_JQ_SPEC_CTRS='((.spec.containers // []) + (.spec.initContainers // []))'
_JQ_CS='((.status.containerStatuses // []) + (.status.initContainerStatuses // []))'
_JQ_CTRS='((.containers // []) + (.initContainers // []))'

# Вспомогательная jq-функция для поиска спеки контейнера (используется в OOM и Image errors)
# Передается как аргумент --argjson в вызовы jq.
_JQ_DEF_SPEC_FOR_CONTAINER='def spec_for_container($spec_ctrs; $cs_name): $spec_ctrs[] | select(.name == $cs_name);'

# Назначение:
#   Возвращает TSV-строки рестартов заданного вида (concerning | benign)
#   с возрастом пода и временем последнего рестарта.
# Вход:
#   $1 — JSON-вывод `kubectl get pods -o json`;
#   $2 — вид: "concerning" (CrashLoop/exit!=0,143) или "benign" (exit 0/143);
#   $3 — regex имён-исключений (RESTART_SKIP_PATTERN);
#   $4 — минимальный restartCount для попадания в выборку.
# Выход:
#   stdout — TSV: pod, ctr, rc, reason, exit, state, age_sec, finishedAt.
_get_restarts_by_kind() {
    local pods_json="$1" kind="$2" skip_pattern="$3" min_restarts="$4"
    local jq_cond=""
    if [[ "$kind" == "concerning" ]]; then
        jq_cond='select(
            (.state.waiting.reason == "CrashLoopBackOff")
            or (.restartCount >= $min and ((.lastState.terminated.exitCode // 0) as $e | $e != 0 and $e != 143))
        )'
    else
        jq_cond='select(
            .restartCount >= $min
            and .state.waiting.reason != "CrashLoopBackOff"
            and .lastState.terminated != null
            and ((.lastState.terminated.exitCode // 0) as $e | $e == 0 or $e == 143)
        )'
    fi

    printf '%s\n' "$pods_json" | jq -r --arg skip "$skip_pattern" --argjson min "$min_restarts" "
        (now | floor) as \$now |
        .items[] |
        .metadata.creationTimestamp as \$ct |
        (try (\$ct | fromdateiso8601) catch 0) as \$ct_epoch |
        (\$now - \$ct_epoch) as \$age |
        .metadata.name as \$p |
        ${_JQ_CS}[] | select(.restartCount > 0) |
        select(.name | test(\$skip) | not) |
        ${jq_cond} |
        \"\(\$p)\t\(.name)\t\(.restartCount)\t\(.lastState.terminated.reason // .state.waiting.reason // \"-\")\t\(.lastState.terminated.exitCode // \"-\")\t\(.state.waiting.reason // (if .state.running then \"running\" else \"-\" end))\t\(\$age)\t\(.lastState.terminated.finishedAt // \"\")\"
    "
}

# Назначение:
#   Выбирает из JSON-списка подов один объект по имени пода.
# Вход:
#   $1 — JSON-вывод `kubectl get pods -o json`;
#   $2 — имя пода.
# Выход:
#   stdout — JSON-объект пода (пусто, если не найден).
_jq_pod_by_name() {
    local json="$1" pod="$2"
    printf '%s\n' "$json" | jq --arg p "$pod" '.items[] | select(.metadata.name == $p)'
}

# ================================== SUMMARY ==================================

# Назначение:
#   Добавляет запись в глобальный SUMMARY.
# Вход:
#   $1 — уровень (0=critical, 1=warning, 2=info);
#   $2... — текст сообщения.
summary_add() {
    local level="$1"; shift
    SUMMARY_ISSUES+=("${level}"$'\t'"$*")
}

# Назначение:
#   Печатает итоговый SUMMARY: сортировка по уровню, обрезка до SUMMARY_MAX.
print_summary() {
    log_section "SUMMARY"

    if (( ${#SUMMARY_ISSUES[@]} == 0 )); then
        ok "no critical issues detected"
        return
    fi

    local total=${#SUMMARY_ISSUES[@]}
    printf '%s\n' "${SUMMARY_ISSUES[@]}" \
        | sort -t$'\t' -k1,1n -k2,2 \
        | head -n "$SUMMARY_MAX" \
        | while IFS=$'\t' read -r level msg; do
            case "$level" in
                0) err "$msg" ;;
                1) warn "$msg" ;;
                *) printf '  %sℹ%s %s\n' "$CYN" "$NC" "$msg" ;;
            esac
        done

    if (( total > SUMMARY_MAX )); then
        printf '  %sℹ%s ... and %d more (raise SUMMARY_MAX to see all)\n' "$CYN" "$NC" $(( total - SUMMARY_MAX ))
    fi
}

# Назначение:
#   Обработчик SIGTERM от timeout: печатает причину обрыва и частичный SUMMARY.
_on_term() {
    trap '' TERM   # защита от повторного входа
    printf '\n%s✖ Прервано по таймауту: SCRIPT_TIMEOUT=%ss (прошло %ss). Отчёт неполный.%s\n' \
        "$RED" "$SCRIPT_TIMEOUT" "$SECONDS" "$NC" >&2
    summary_add 0 "diagnostics interrupted by SCRIPT_TIMEOUT=${SCRIPT_TIMEOUT}s — report is incomplete"
    print_summary
    exit 143
}

# Назначение:
#   Проверяет, остался ли запас времени до SCRIPT_TIMEOUT.
# Выход:
#   0 — можно запускать тяжёлую проверку; 
#   1 — пора сворачиваться.
_budget_left() {
    local reserve="${SOFT_DEADLINE_RESERVE:-45}"
    (( SCRIPT_TIMEOUT == 0 )) && return 0
    (( SECONDS < SCRIPT_TIMEOUT - reserve ))
}

# Назначение:
#   Помечает секцию как пропущенную из-за исчерпания бюджета времени.
# Вход:
#   $1 — имя секции.
_skip_for_budget() {
    warn "$1 пропущено: остаток бюджета SCRIPT_TIMEOUT < ${SOFT_DEADLINE_RESERVE}s (прошло ${SECONDS}s из ${SCRIPT_TIMEOUT}s)"
    summary_add 1 "$1 skipped: SCRIPT_TIMEOUT budget exhausted (raise SCRIPT_TIMEOUT)"
}

# =============================== OUTPUT HELPERS ==============================

# Назначение:
#   Печатает заголовок секции отчёта с отступами и цветом.
# Вход:
#   $1 — текст заголовка.
log_section() {
    printf '\n%s--- %s ---%s\n' "$BLD$CYN" "$1" "$NC"
}

# Назначение:
#   Печатает заголовок секции в стиле ═══ TITLE ═══.
# Вход:
#   $1 — текст заголовка.
log_section_heavy() {
    local title="$1"
    local total_len=51
    local text_len=$(( ${#title} + 2 ))
    local pad_len=$(( total_len - text_len ))
    (( pad_len < 0 )) && pad_len=0
    local left_len=$(( pad_len / 2 ))
    local right_len=$(( pad_len - left_len ))
    local left
    left=$(printf '═%.0s' $(seq 1 $left_len))
    local right
    right=$(printf '═%.0s' $(seq 1 $right_len))
    printf '\n%s%s %s %s%s\n' "$BLD$CYN" "$left" "$title" "$right" "$NC"
}

# Назначение:
#   Печатает строку "ключ — значение" в выровненном формате.
# Вход:
#   $1 — ключ;
#   $2 — значение.
kv() {
    printf '  %-21s %s\n' "$1" "$2"
}

# Назначение:
#   Печатает предупреждение (жёлтый).
warn() { printf '  %s⚠ %s%s\n' "$YEL" "$*" "$NC"; }

# Назначение:
#   Печатает ошибку (красный).
err() { printf '  %s✖ %s%s\n' "$RED" "$*" "$NC"; }

# Назначение:
#   Печатает успех (зелёный).
ok() { printf '  %s✔ %s%s\n' "$GRN" "$*" "$NC"; }

# Назначение: печатает имя пода/контейнера в стандартном формате (✖ pod/ctr)
_print_pod_ctr() {
    local mark="${1:-✖}" pod="$2" ctr="$3"
    local color=""
    case "$mark" in
        "✖") color="$RED" ;;
        "✔") color="$GRN" ;;
        "⚠") color="$YEL" ;;
        "ℹ") color="$CYN" ;;
    esac
    if [[ "$mark" == "ℹ" ]]; then
        printf '    %s%s%s %s/%s\n' "$color" "$mark" "$NC" "$(_shorten_pod_name "$pod")" "$(_shorten_pod_name "$ctr")"
    else
        printf '    %s%s %s/%s%s\n' "$color" "$mark" "$(_shorten_pod_name "$pod")" "$(_shorten_pod_name "$ctr")" "$NC"
    fi
}

# Назначение: печатает заголовок подсекции (с пустой строкой перед)
_print_sub_section() {
    echo; echo "  $1"
}

# Назначение:
#   Печатает заголовочный блок отчёта: namespace, время запуска.
print_header() {
    local title="$DIAG_TITLE"
    local pad="${DIAG_HEADER_PAD:-18}"
    local line_len=$(( ${#title} + 2 + 2 * pad ))
    local line left right
    line=$(printf '=%.0s' $(seq 1 "$line_len"))
    left=$(printf '=%.0s' $(seq 1 "$pad"))
    right=$(printf '=%.0s' $(seq 1 "$pad"))
    echo
    printf '%s%s %s %s%s\n' "$GRN" "$left" "$title" "$right" "$NC"
    printf 'Namespace: %s\n' "$NS"
    printf 'Time:      %s\n' "$(date '+%Y-%m-%d %H:%M:%S')"
    printf '%s%s%s\n' "$GRN" "$line" "$NC"
}

# Назначение:
#   Формирует суффикс "~N/day, last X ago" для строки рестартов.
# Вход:
#   $1 — restartCount;
#   $2 — возраст пода в секундах (пусто — не считать rate);
#   $3 — ISO-время последнего terminated (finishedAt), может быть пустым.
# Выход:
#   stdout — строка-суффикс; пустая строка, если данных недостаточно.
# Примечание:
#   Rate считается только при возрасте > RATE_MIN_AGE_SEC.
_rate_and_last() {
    local rc="$1" age="$2" last_ts="$3" out=""
    local _min_age="${RATE_MIN_AGE_SEC:-600}"
    if [[ -n "$age" && "$age" =~ ^[0-9]+$ ]] && (( age > _min_age )); then
        out="~$(( rc * 86400 / age ))/day"
    fi
    if [[ -n "$last_ts" ]]; then
        local last_epoch; last_epoch=$(date -d "$last_ts" +%s 2>/dev/null || echo 0)
        if (( last_epoch > 0 )); then
            local diff=$(( $(date +%s) - last_epoch )) ago
            if   (( diff < 60 ));    then ago="${diff}s ago"
            elif (( diff < 3600 ));  then ago="$(( diff / 60 ))m ago"
            elif (( diff < 86400 )); then ago="$(( diff / 3600 ))h ago"
            else                          ago="$(( diff / 86400 ))d ago"
            fi
            if [[ -n "$out" ]]; then out="$out, last $ago"; else out="last $ago"; fi
        fi
    fi
    echo "$out"
}

# Вызывать в начале тяжёлой функции проверки
_start_timer() {
    _SEC_START=$SECONDS
}

# Вызывать в конце функции проверки. Печатает длительность.
_end_timer() {
    local duration=$(( SECONDS - _SEC_START ))
    printf '\n  %s[Execution time: %ss]%s\n' "$GRN" "$duration" "$NC"
}

# ================================ UNIT PARSING ===============================

# Назначение:
#   Приводит CPU из формата k8s к миллиCPU (целое число).
# Вход:
#   $1 — строка CPU ("500m", "2", "100000n", "100u").
# Выход:
#   stdout — целое число миллиCPU; пустая строка, если вход пуст.
cpu_to_milli() {
    local v="$1"
    [[ -z "$v" || "$v" == "-" ]] && { echo ""; return; }

    local num suffix
    if [[ "$v" =~ ^([0-9]+)([A-Za-z]*)$ ]]; then
        num="${BASH_REMATCH[1]}"; suffix="${BASH_REMATCH[2]}"
    else
        echo ""; return
    fi

    case "$suffix" in
        m) echo "$num" ;;
        n) echo $(( num / 1000000 )) ;;
        u) echo $(( num / 1000 )) ;;
        "") echo $(( num * 1000 )) ;;
        *) echo "" ;;
    esac
}

# Назначение:
#   Приводит память из формата k8s к MiB (целое число).
# Вход:
#   $1 — строка памяти (Ki/Mi/Gi/Ti, K/M/G/T, байты).
# Выход:
#   stdout — целое число MiB; пустая строка, если вход пуст.
mem_to_mi() {
    local v="$1"
    [[ -z "$v" || "$v" == "-" ]] && { echo ""; return; }

    local num suffix
    if [[ "$v" =~ ^([0-9]+)([A-Za-z]*)$ ]]; then
        num="${BASH_REMATCH[1]}"; suffix="${BASH_REMATCH[2]}"
    else
        echo ""; return
    fi

    case "$suffix" in
        Ei) echo $(( num * 1024 * 1024 * 1024 * 1024 )) ;;
        Pi) echo $(( num * 1024 * 1024 * 1024 )) ;;
        Ti) echo $(( num * 1024 * 1024 )) ;;
        Gi) echo $(( num * 1024 )) ;;
        Mi) echo "$num" ;;
        Ki) echo $(( num / 1024 )) ;;
        E)  echo $(( num * 1000000000000000000 / 1048576 )) ;;
        P)  echo $(( num * 1000000000000000 / 1048576 )) ;;
        T)  echo $(( num * 1000000000000 / 1048576 )) ;;
        G)  echo $(( num * 1000000000 / 1048576 )) ;;
        M)  echo $(( num * 1000000 / 1048576 )) ;;
        K|k) echo $(( num * 1000 / 1048576 )) ;;
        m)  echo $(( num / 1048576000 )) ;;
        n)  echo $(( num / 1048576000000000 )) ;;
        "") echo $(( num / 1048576 )) ;;
        *)  echo "" ;;
    esac
}

# Назначение:
#   Переводит строку размера из вывода nats CLI ("511 MiB", "7.1 GiB") в MB.
# Вход:
#   $1 — строка размера.
# Выход:
#   stdout — целое число мегабайт.
_size_to_mb() {
    local v="$1"

    if [[ "$v" =~ ^([0-9.]+)[[:space:]]*([A-Za-z]+)$ ]]; then
        local num="${BASH_REMATCH[1]}"
        local unit="${BASH_REMATCH[2]}"
        local int_num="${num%.*}"

        [[ -z "$int_num" ]] && int_num=0

        case "$unit" in
            B)       echo 0 ;;
            KiB|KB)  echo $(( int_num / 1024 )) ;;
            MiB|MB)  echo "$int_num" ;;
            GiB|GB)  echo $(( int_num * 1024 )) ;;
            *)       echo 0 ;;
        esac
    else
        echo 0
    fi
}

# Назначение:
#   Переводит NATS-строку max_file_store в байты для сортировки.
# Вход:
#   $1 — строка размера (например, "1Gi", "512Mi", "1000000").
# Выход:
#   stdout — целое число байт; 0 для пустого/неизвестного.
_mfs_to_bytes() {
    local v="$1"
    [[ -z "$v" ]] && { echo 0; return; }

    local num unit
    if [[ "$v" =~ ^([0-9]+)([A-Za-z]+)?$ ]]; then
        num="${BASH_REMATCH[1]}"
        unit="${BASH_REMATCH[2]:-}"
    else
        echo 0; return
    fi

    case "$unit" in
        Ki) echo $(( num * 1024 )) ;;
        Mi) echo $(( num * 1024 * 1024 )) ;;
        Gi) echo $(( num * 1024 * 1024 * 1024 )) ;;
        Ti) echo $(( num * 1024 * 1024 * 1024 * 1024 )) ;;
        K|k) echo $(( num * 1000 )) ;;
        M)   echo $(( num * 1000000 )) ;;
        G)   echo $(( num * 1000000000 )) ;;
        T)   echo $(( num * 1000000000000 )) ;;
        "")  echo "$num" ;;
        *)   echo 0 ;;
    esac
}

# Назначение:
#   Форматирует байты в человекочитаемый вид (GB, MB, KB).
# Вход:
#   $1 — целое число байт.
# Выход:
#   stdout — строка вида "33 GB", "195 KB".
_format_size() {
    local v="${1:-0}"
    if (( v >= 1073741824 )); then
        echo "$((v / 1073741824)) GB"
    elif (( v >= 1048576 )); then
        echo "$((v / 1048576)) MB"
    elif (( v >= 1024 )); then
        echo "$((v / 1024)) KB"
    else
        echo "${v} B"
    fi
}

# Назначение:
#   Обрезает строку до указанной ширины, вставляя "..." посередине.
# Вход:
#   $1 — исходная строка (например, "pod/container");
#   $2 — максимальная ширина.
# Выход:
#   stdout — строка не длиннее $2; если исходная короче, возвращается как есть.
_truncate_name() {
    local name="$1" max="$2"
    if (( ${#name} <= max )); then echo "$name"; return; fi
    if (( max < 5 )); then echo "${name:0:max}"; return; fi
    local keep=$(( (max - 3) / 2 ))
    echo "${name:0:keep}...${name: -$keep}"
}

# Назначение:
#   Возвращает строку из $2 копий $1.
# Вход:
#   $1 — символ/строка;
#   $2 — количество повторов.
# Выход:
#   stdout — повторённая строка.
_repeat_char() {
    local ch="$1" n="$2" out=""
    local i
    for (( i = 0; i < n; i++ )); do out+="$ch"; done
    printf '%s' "$out"
}

# Назначение:
#   Сжимает длинные имена подов и контейнеров в компактную форму.
#   Поддерживает три формата:
#     pod:       <prefix>.<uuid>-<name>-<hash>-<rand>
#     container: <uuid>-<name>
#   Для остальных имён (без UUID) возвращает исходное имя без изменений.
# Вход:
#   $1 — имя пода или контейнера из Kubernetes.
# Выход:
#   stdout — сокращённое имя (или исходное, если сокращать не имеет смысла).
_shorten_pod_name() {
    local name="$1"
    local uuid_re='[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}'
    local result="$name"

    # 1) Pod с двумя суффиксами: <prefix>.<uuid>-<name>-<hash>-<rand>
    if [[ "$name" =~ ^(.+\.)($uuid_re)-(.+)-([0-9a-z]+)-([0-9a-z]+)$ ]]; then
        local prefix="${BASH_REMATCH[1]}"
        local uuid="${BASH_REMATCH[2]}"
        local mid="${BASH_REMATCH[3]}"
        local hash="${BASH_REMATCH[4]}"
        local rand="${BASH_REMATCH[5]}"
        result="${prefix}${uuid:0:8}-...-${mid}-${hash:0:5}...${rand: -1}"
    # 2) Pod с одним суффиксом: <prefix>.<uuid>-<name>-<hash>
    elif [[ "$name" =~ ^(.+\.)($uuid_re)-(.+)-([0-9a-z]+)$ ]]; then
        local prefix="${BASH_REMATCH[1]}"
        local uuid="${BASH_REMATCH[2]}"
        local mid="${BASH_REMATCH[3]}"
        local hash="${BASH_REMATCH[4]}"
        result="${prefix}${uuid:0:8}-...-${mid}-${hash:0:5}"
    # 3) Container: <uuid>-<name>
    elif [[ "$name" =~ ^($uuid_re)-(.+)$ ]]; then
        local uuid="${BASH_REMATCH[1]}"
        local mid="${BASH_REMATCH[2]}"
        result="${uuid:0:8}-...-${mid}"
    fi

    if (( ${#result} < ${#name} )); then
        echo "$result"
    else
        echo "$name"
    fi
}

# ================================ LOG PARSING ================================

# Назначение:
#   Очищает строку лога от таймстампов, JSON-обёрток и префиксов,
#   оставляя только осмысленный текст ошибки.
# Вход:
#   $1 — исходная строка лога.
# Выход:
#   stdout — очищенная строка (до 250 символов).
_clean_log_line() {
    local line="$1"
    local esc=$'\033'
    line=$(printf '%s' "$line" | sed -E "s/${esc}\[[0-9;]*[a-zA-Z]//g")

    # JSON-логи: парсим через jq
    if [[ "$line" =~ ^\{.*\} ]]; then
        local jq_out
        jq_out=$(echo "$line" | jq -r '
            def get_err:
                if type == "object" then
                    .message // .metatype // .code // .err.message // .err.metatype // .err.code // (tostring)
                else 
                    tostring 
                end;
            def fmt_level:
                if type == "number" then
                    (if . >= 60 then "FATAL" elif . >= 50 then "ERROR" elif . >= 40 then "WARN" elif . >= 30 then "INFO" else "DEBUG" end)
                else 
                    tostring 
                end;
            [ 
                (if .level then "[" + (.level|fmt_level) + "]" else empty end),
                (.msg // .message // .fields.message // empty | tostring),
                (.error // .err // empty | get_err) 
            ]
            | map(select(. != "" and . != "null")) 
            | join(" | ")
        ' 2>/dev/null | tr '\n' ' ')

        if [[ -n "$jq_out" ]]; then
            echo "$jq_out" | cut -c1-250
            return
        fi
    fi

    # Не-JSON: удаляем таймстампы и префиксы
    local clean="$line"
    # Удаляем ISO-таймстампы
    clean=$(echo "$clean" | sed -E 's/^[[:space:]]*[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?Z?[[:space:]]*//')
    clean=$(echo "$clean" | sed -E 's/^[[:space:]]*[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?[[:space:]]*//')
    # Удаляем NATS-таймстамп
    clean=$(echo "$clean" | sed -E 's/^(\[[0-9]+\][[:space:]]*)?[0-9]{4}\/[0-9]{2}\/[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?[[:space:]]*//')
    # Удаляем ClickHouse-таймстампы
    clean=$(echo "$clean" | sed -E 's/^[0-9]{4}\.[0-9]{2}\.[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?\s*//')
    # Удаляем префиксы ClickHouse
    clean=$(echo "$clean" | sed -E 's/^\[[ ]*[0-9]+[ ]*\](\s*\{[a-f0-9-]+\})?(\s*<[A-Za-z]+>)?\s*//')
    # Удаляем NATS-префиксы
    clean=$(echo "$clean" | sed -E 's/^\[[0-9]+\]\s*[0-9]{4}\/[0-9]{2}\/[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?\s*//')
    # Удаляем уровни логирования (ERROR, WARN, INFO)
    clean=$(echo "$clean" | sed -E 's/^[[:space:]]*(ERROR|WARN|WARNING|FATAL|INFO|DEBUG|TRACE)[[:space:]]+//I')
    # Удаляем скобочные уровни ([ERR], [WRN])
    clean=$(echo "$clean" | sed -E 's/^\[(ERR|WRN|WARNING|FTL|INF|DBG)\]\s*//')
    # Удаляем logfmt-префиксы
    clean=$(echo "$clean" | sed -E 's/^time=[^ ]+[[:space:]]+level=[^ ]+([[:space:]]+source=[^ ]+)?[[:space:]]+msg="//')
    # Vector: вырезаем префиксы source{...}: / sink{...}
    clean=$(echo "$clean" | sed -E 's/^([a-z_]+\{[^}]*\}:)+ *//')

    if [[ "$clean" =~ ^vector::[^[:space:]]+$ ]]; then
        clean="${clean} (message truncated at 250 chars)"
    fi

    echo "$clean" | cut -c1-250
}

# Назначение:
#   Проверяет, является ли строка лога "серьёзной" (warn/error/fatal).
# Вход:
#   $1 — строка лога.
# Возврат:
#   0 — строка серьёзная;
#   1 — строка не серьёзная (debug/info/trace).
_is_severe_log() {
    local line="$1"
    local esc=$'\033'
    line=$(printf '%s' "$line" | sed -E "s/${esc}\[[0-9;]*[a-zA-Z]//g")

    if [[ "$line" =~ ^\{.*\} ]]; then
        local lvl
        lvl=$(echo "$line" | jq -r '.level // empty' 2>/dev/null)
        if [[ "$lvl" =~ ^[0-9]+$ ]]; then
            (( lvl >= LOG_SEVERITY_MIN_LEVEL )) && return 0 || return 1
        fi
        if [[ "$lvl" =~ ^(error|warn|fatal|panic)$ ]]; then return 0; fi
        if [[ "$lvl" =~ ^(debug|info|trace)$ ]]; then return 1; fi
        return 0
    fi
    if echo "$line" | grep -qwiE 'DEBUG|DBG|INFO|INF|TRACE|TRC'; then
        return 1
    fi

    return 0
}

# Назначение:
#   Печатает уникальные строки с count-префиксом, top N по частоте.
# Вход:
#   $1 — multiline-строка (уже очищенные ошибки).
_print_grouped_errors() {
    local cleaned="$1"
    local limit="${LOG_MAX_UNIQUE:-5}"
    local result

    result=$(printf '%s\n' "$cleaned" \
        | grep -v '^$' \
        | sed -E '
            s/^GMT //;
            s/(duration_seconds|request_id|time|timestamp)=[^ ]+/\1=*/g;
            s/\[[0-9]{5,}\]/[N]/g;
            s/at character [0-9]+/at character N/g;
            s/has been suppressed [0-9]+ times/has been suppressed/g;
            s/is being suppressed to avoid flooding/is being suppressed/g;
        ' \
        | sort | uniq -c | sort -rn)

    if (( limit > 0 )); then
        result=$(printf '%s\n' "$result" | head -n "$limit")
    fi

    printf '%s\n' "$result" | sed -E 's/^[[:space:]]*([0-9]+)[[:space:]]+/    \1× /'
}

# =============================== KUBECTL HELPERS =============================

# Назначение:
#   Извлекает причину FailedScheduling для pending-пода из events.
# Вход:
#   $1 — имя пода.
# Выход:
#   stdout — строка с сообщением события (до 200 символов) или пустая строка.
_get_pod_scheduling_reason() {
    local pod="$1"
    local events_json
    events_json=$(_k8s_get events)
    [[ "$events_json" == "{}" ]] && return

    printf '%s\n' "$events_json" | jq -r --arg pod "$pod" '
        .items[] |
        select(.involvedObject.name == $pod
               and .involvedObject.kind == "Pod"
               and .type == "Warning"
               and .reason == "FailedScheduling") |
        .message
    ' 2>/dev/null | tail -n 1 | cut -c1-200
}

# Назначение:
#   Возвращает JSON-вывод `kubectl get <resource>` с кэшированием.
#   Повторные вызовы с теми же аргументами не обращаются к API.
# Вход:
#   $1 — ресурс (pods, configmaps, secrets, jobs, ingress, pdb,
#       resourcequota, limitrange, endpoints, services);
#   $2 — область: "ns" (по умолчанию) или "cluster".
# Выход:
#   stdout — JSON-строка; "{}" при ошибке API.
# Примечание:
#   Используется для устранения дублирующих kubectl-вызовов между
#   check_* функциями. Кэш живёт всё время выполнения скрипта.
_k8s_get() {
    local resource="$1"
    local scope="${2:-ns}"
    local key="${scope}:${resource}:${NS}"

    if [[ -z "${_K8S_CACHE[$key]+x}" ]]; then
        local out
        if [[ "$scope" == "cluster" ]]; then
            out=$(kubectl get "$resource" -o json 2>/dev/null || echo "{}")
        else
            out=$(kubectl get "$resource" -n "$NS" -o json 2>/dev/null || echo "{}")
        fi
        _K8S_CACHE[$key]="$out"
    fi
    printf '%s\n' "${_K8S_CACHE[$key]}"
}

# Назначение:
#   Ищет под по именам-кандидатам (используется для NATS/PostgreSQL).
# Вход:
#   $1 — имя по умолчанию (проверяется первым);
#   $2 — regex-паттерн для fallback-поиска.
# Выход:
#   stdout — имя найденного пода; пустая строка, если ничего не нашлось.
_resolve_pod() {
    local default="$1" pattern="$2"

    if kubectl get pod -n "$NS" "$default" >/dev/null 2>&1; then
        echo "$default"
        return
    fi

    kubectl get pods -n "$NS" -o name 2>/dev/null \
        | sed -E 's#^(pods|pod)/##' \
        | grep -E "$pattern" \
        | head -1
}

# Назначение:
#   Собирает уникальные имена ConfigMap, на которые ссылаются workload'ы namespace.
# Выход:
#   stdout — список имён ConfigMap, по одному на строку.
_collect_cm_refs() {
    local pod_specs
    pod_specs=$(
        for kind in pods deployments statefulsets daemonsets jobs cronjobs; do
            local res
            res=$(_k8s_get "$kind")
            [[ "$res" != "{}" ]] && printf '%s\n' "$res"
        done | jq -s '
            [
                .[]?.items[]? |
                .spec |
                if .containers then .
                elif .template.spec.containers then .template.spec
                elif .jobTemplate.spec.template.spec.containers then .jobTemplate.spec.template.spec
                else empty end
            ]
        '
    )

    [[ -z "$pod_specs" ]] && pod_specs='[]'

    printf '%s' "$pod_specs" | jq -r "
.[] |
(
((.volumes // [])[]? | .configMap.name),
(${_JQ_CTRS}[]? | .envFrom[]?.configMapRef.name),
(${_JQ_CTRS}[]? | .env[]?.valueFrom?.configMapKeyRef.name)
) | select(. != null)
" | sort -u
}

# Назначение:
#   Собирает уникальные имена Secret, на которые ссылаются workload'ы и Ingress'ы.
# Выход:
#   stdout — список имён Secret, по одному на строку.
_collect_secret_refs() {
    local pod_specs
    pod_specs=$(
        for kind in pods deployments statefulsets daemonsets jobs cronjobs; do
            local res
            res=$(_k8s_get "$kind")
            [[ "$res" != "{}" ]] && printf '%s\n' "$res"
        done | jq -s '
            [
                .[]?.items[]? |
                .spec |
                if .containers then .
                elif .template.spec.containers then .template.spec
                elif .jobTemplate.spec.template.spec.containers then .jobTemplate.spec.template.spec
                else empty end
            ]
        '
    )

    [[ -z "$pod_specs" ]] && pod_specs='[]'

    local sec_refs
    sec_refs=$(printf '%s' "$pod_specs" | jq -r "
        .[] |
        (
            ((.volumes // [])[]? | .secret.secretName),
            ((.volumes // [])[]? | .projected.sources[]?.secret.name),
            (${_JQ_CTRS}[]? | .envFrom[]?.secretRef.name),
            (${_JQ_CTRS}[]? | .env[]?.valueFrom?.secretKeyRef.name),
            ((.imagePullSecrets // [])[]? | .name)
        ) | select(. != null)
    ")

    local ingress_sec_refs ingress_json
    ingress_json=$(_k8s_get ingress)
    ingress_sec_refs=$(printf '%s\n' "$ingress_json" | jq -r '
        .items[]?.spec.tls[]?.secretName | select(. != null)
    ' 2>/dev/null || true)

    printf '%s\n%s\n' "$sec_refs" "$ingress_sec_refs" | sort -u | grep -v '^$' || true
}

# Назначение:
#   Выполняет psql-запрос с fallback на bitnami-путь.
# Вход:
#   $1 — имя пода PostgreSQL;
#   $2 — имя базы данных;
#   $3 — SQL-запрос.
# Выход:
#   stdout — результат запроса; пустая строка при ошибке;
#   stderr — текст ошибки (если есть).
_run_psql() {
    local pod="$1" db="$2" query="$3"
    local ctr="${POSTGRES_CONTAINER:-postgresql}"
    local out
    out=$(timeout "${EXEC_TIMEOUT}s" kubectl exec -n "$NS" "$pod" -c "$ctr" -- \
        psql -U "$POSTGRES_USER" -d "$db" -tAc "$query" 2>&1) && { echo "$out"; return 0; }
    out=$(timeout "${EXEC_TIMEOUT}s" kubectl exec -n "$NS" "$pod" -c "$ctr" -- \
        /opt/bitnami/postgresql/bin/psql -U "$POSTGRES_USER" -d "$db" -tAc "$query" 2>&1) && { echo "$out"; return 0; }
    echo "$out"
    return 1
}

# Назначение:
#   Проверяет готовность PostgreSQL с fallback на bitnami-путь и psql.
# Вход:
#   $1 — имя пода PostgreSQL.
# Выход:
#   stdout — "ok" при успехе, "fail:<reason>" при провале.
_run_pg_isready() {
    local pod="$1"
    local ctr="${POSTGRES_CONTAINER:-postgresql}"
    local err reason psql_out

    if err=$(timeout "${EXEC_TIMEOUT}s" kubectl exec -n "$NS" "$pod" -c "$ctr" -- \
            pg_isready -h 127.0.0.1 -p 5432 -t 5 2>&1 >/dev/null); then
        echo "ok"; return 0
    fi
    reason=$(printf '%s\n' "$err" | head -n 1)

    if [[ "$reason" == *"executable file not found"* || "$reason" == *"no such file"* ]]; then
        if err=$(timeout "${EXEC_TIMEOUT}s" kubectl exec -n "$NS" "$pod" -c "$ctr" -- \
                /opt/bitnami/postgresql/bin/pg_isready -h 127.0.0.1 -p 5432 -t 5 2>&1 >/dev/null); then
            echo "ok"; return 0
        fi
        reason=$(printf '%s\n' "$err" | head -n 1)
    fi

    psql_out=$(_run_psql "$pod" postgres "SELECT 1;" 2>/dev/null)
    if [[ "$psql_out" == "1" ]]; then
        echo "ok"; return 0
    fi

    echo "fail:${reason:-unknown} (container=$ctr)"
    return 1
}

# ============================ MODULE VERSIONS ================================

# Назначение:
#   Собирает текущие версии модулей из ConfigMap `evo.<mod>-release-info`
#   и сверяет их с реальными тегами образов в Deployments/StatefulSets.
_collect_current_modules() {
    CURRENT_MODULES=()
    declare -A RUNNING_TAGS=()
    
    local cm_json dep_json st_json
    cm_json=$(_k8s_get configmaps)
    dep_json=$(_k8s_get deployments)
    st_json=$(_k8s_get statefulsets)
    
    # Защита от пустых ответов API
    [[ -z "$cm_json"  ||  "$cm_json" == "{}" ]] &&  cm_json='{"items":[]}'
    [[ -z "$dep_json" || "$dep_json" == "{}" ]] && dep_json='{"items":[]}'
    [[ -z "$st_json"  ||  "$st_json" == "{}" ]] &&  st_json='{"items":[]}'

    # 1. Парсим ConfigMap (исторические данные)
    local cm_parsed
    cm_parsed=$(printf '%s' "$cm_json" | jq -r '
        .items[] |
        select(.metadata.name | test("^evo\\..+-release-info$")) |
        (.data.MODULE_NAME // (.metadata.name | sub("-release-info$"; "")) | gsub("^\\s+|\\s+$"; "")) as $mod |
        (.data.RELEASE_VERSION // "" | gsub("^\\s+|\\s+$"; "")) as $ver |
        (.data.RELEASE_TAG // .data.RELEASE_VERSION // "" | gsub("^\\s+|\\s+$"; "")) as $tag |
        (.data.RELEASE_COMMIT  // "" | gsub("^\\s+|\\s+$"; "")) as $com |
        (.data.INSTALL_DATE    // "" | gsub("^\\s+|\\s+$"; "")) as $date |
        select($ver != "") |
        "\($mod)\t\($ver)\t\($com)\t\($date)\t\($tag)"
    ' 2>/dev/null)

    while IFS=$'\t' read -r _m _v _c _d _rt; do
        [[ -z "$_m" ]] && continue
        if [[ "$_d" == *T* ]]; then
            _d="${_d//T/ }"
            _d="${_d%%+*}"
            _d="${_d%%Z*}"
        fi
        CURRENT_MODULES["$_m"]="${_v}"$'\x1f'"${_c}"$'\x1f'"${_d}"$'\x1f'"${_rt}"
    done <<< "$cm_parsed"

    # 2. Парсим реальные теги образов из Deployments/StatefulSets
    local img_parsed
    img_parsed=$(printf '%s\n%s' "$dep_json" "$st_json" | jq -s -r '
        [.[] | .items // [] | .[]] |
        map(
            select(.metadata.name | test("^evo\\.[a-z]+\\.")) |
            .metadata.name as $name |
            ($name | split(".")[0:2] | join(".")) as $module |
            (.spec.template.spec.containers // [] | map(select(.name | test("reloader|prom-exporter|nats-box|istio-proxy|linkerd-proxy|vector-sidecar"; "i") | not)) | .[0]) as $main_ctr |
            ($main_ctr.image // "") as $img |
            ($img | split(":") | if length > 1 then .[1] | split("@")[0] else "latest" end) as $tag |
            {module: $module, tag: $tag, name: $name, priority: (if ($name | endswith(".bff")) then 0 else 1 end)}
        ) |
        sort_by(.module, .priority) |
        group_by(.module) |
        map(.[0]) |
        .[] | "\(.module)\t\(.tag)"
    ' 2>/dev/null)

    while IFS=$'\t' read -r _mod _tag; do
        [[ -n "$_mod" && -n "$_tag" ]] && RUNNING_TAGS["$_mod"]="$_tag"
    done <<< "$img_parsed"

    # 3. Объединяем
    for _m in "${!CURRENT_MODULES[@]}"; do
        local _running="${RUNNING_TAGS[$_m]:-}"
        if [[ -n "$_running" ]]; then
            CURRENT_MODULES["$_m"]="${CURRENT_MODULES[$_m]}"$'\x1f'"$_running"
        else
            CURRENT_MODULES["$_m"]="${CURRENT_MODULES[$_m]}"$'\x1f'"-"
        fi
    done

    # 4. Добавляем модули, которые работают, но не имеют ConfigMap
    for _m in "${!RUNNING_TAGS[@]}"; do
        if [[ -z "${CURRENT_MODULES[$_m]:-}" ]]; then
            CURRENT_MODULES["$_m"]="-"$'\x1f'"-"$'\x1f'"-"$'\x1f'"-"$'\x1f'"${RUNNING_TAGS[$_m]}"
        fi
    done
}

# Назначение:
#   Печатает таблицу.
_print_modules_table() {
    local -A _all=()
    local _m
    for _m in "${!CURRENT_MODULES[@]}"; do _all["$_m"]=1; done
    (( ${#_all[@]} == 0 )) && return

    local _sorted
    _sorted=$(printf '%s\n' "${!_all[@]}" | sort)

    # ---- Динамическая ширина столбцов ----
    local _H_MOD="MODULE"
    local _H_VER="VERSION"
    local _H_COM="COMMIT"
    local _H_DAT="INSTALL DATE"
    local _H_RUN="RUNNING TAG"

    local _w_mod=${#_H_MOD} _w_ver=${#_H_VER} _w_com=${#_H_COM} _w_dat=${#_H_DAT} _w_run=${#_H_RUN}

    # Расчет ширины колонок
    while IFS= read -r _m; do
        (( ${#_m} > _w_mod )) && _w_mod=${#_m}
        local _cur="${CURRENT_MODULES[$_m]:-}"
        if [[ -n "$_cur" ]]; then
            local _v _c _d _rt _r
            IFS=$'\x1f' read -r _v _c _d _rt _r <<< "$_cur"
            [[ -z "$_v" ]] && _v="-"
            [[ -z "$_c" ]] && _c="-"
            [[ -z "$_d" ]] && _d="-"
            [[ -z "$_r" ]] && _r="-"
            (( ${#_v} > _w_ver )) && _w_ver=${#_v}
            (( ${#_c} > _w_com )) && _w_com=${#_c}
            (( ${#_d} > _w_dat )) && _w_dat=${#_d}
            (( ${#_r} > _w_run )) && _w_run=${#_r}
        fi
    done <<< "$_sorted"

    # Ограничители ширины
    (( _w_mod > 25 )) && _w_mod=25
    (( _w_ver > 26 )) && _w_ver=26
    (( _w_com > 15 )) && _w_com=15
    (( _w_dat > 25 )) && _w_dat=25
    (( _w_run > 35 )) && _w_run=35

    # ---- Заголовок ----
    echo
    printf '  %-*s  | %-*s  | %-*s  | %-*s  | %s\n' \
        "$_w_mod"  "$_H_MOD" \
        "$_w_ver"  "$_H_VER" \
        "$_w_com"  "$_H_COM" \
        "$_w_dat"  "$_H_DAT" \
                   "$_H_RUN"

    # ---- Разделитель ----
    printf '  %s|%s|%s|%s|%s\n' \
        "$(_repeat_char '—' $((_w_mod + 2)))" \
        "$(_repeat_char '—' $((_w_ver + 3)))" \
        "$(_repeat_char '—' $((_w_com + 3)))" \
        "$(_repeat_char '—' $((_w_dat + 3)))" \
        "$(_repeat_char '—' $((_w_run + 3)))"

    # ---- Строки ----
    while IFS= read -r _m; do
        local _v="-" _c="-" _d="-" _rt="-" _r="-"
        local _cur="${CURRENT_MODULES[$_m]:-}"
        if [[ -n "$_cur" ]]; then
            IFS=$'\x1f' read -r _v _c _d _rt _r <<< "$_cur"
        fi

        local row_color=""
        if [[ "$_rt" != "-" && "$_r" != "-" && "$_rt" != "$_r" ]]; then
            row_color="$YEL"
        fi

        printf '  %s%-*s  | %-*s  | %-*s  | %-*s  | %s%s\n' \
            "$row_color" \
            "$_w_mod" "$_m" \
            "$_w_ver" "$_v" \
            "$_w_com" "$_c" \
            "$_w_dat" "$_d" \
                      "$_r" "$NC"
    done <<< "$_sorted"
}

# ============================ CHECKS: CLUSTER ================================

# Назначение:
#   Проверяет, что namespace существует и API кластера доступен.
check_namespace() {
    if ! kubectl get namespace "$NS" >/dev/null 2>&1; then
        err "namespace '$NS' not found or API unreachable"
        exit 3
    fi

    local _cm_names
    _cm_names=$(kubectl get cm -n "$NS" -o name 2>/dev/null || true)
    if printf '%s\n' "$_cm_names" \
        | grep -qE '/evo\.|/platform-release-info|/space-controller-extravars|/space-manager-extravars'; then
        IS_EVO_NS=1
    fi
}

# Назначение:
#   Печатает сведения о релизе: версии модулей и способ установки.
#   Стратегия: 
#       1) evoctl instance info; 
#       2) ConfigMap evo.*-release-info; 
#       3) warn.
check_release_info() {
    log_section "RELEASE INFO"
    CURRENT_MODULES=()

    local _product="<no data>" _ver="<no data>" _iface="<no data>"

    # --- 1) Пробуем evoctl ---
    if [[ -f "$EVOCTL_BIN" && -x "$EVOCTL_BIN" ]]; then
        local out
        out=$(timeout "${EVOCTL_TIMEOUT}s" "$EVOCTL_BIN" instance info -n "$NS" 2>&1 || true)
        
        # Проверяем, что это валидный вывод (первая строка содержит "R-Vision EVO Platform")
        if printf '%s\n' "$out" | head -1 | grep -q 'R-Vision EVO Platform'; then
            _product=$(printf '%s\n' "$out" | head -1 | sed -E "s/ in namespace '.*'$//")
            _ver=$(printf '%s\n' "$out" | grep -E '^Version:' | sed 's/^Version:[[:space:]]*//')
            _iface=$(printf '%s\n' "$out" | grep -E '^Interface:' | sed 's/^Interface:[[:space:]]*//')
        fi
    fi

    # --- 2) Fallback на CM platform-release-info или evo.*-release-info ---
    if [[ "$_product" == "<no data>" ]]; then
        local cm_json
        cm_json=$(_k8s_get configmaps)
        if [[ -n "$cm_json" && "$cm_json" != "{}" ]]; then
            # Сначала пробуем platform-release-info
            local plat_info
            plat_info=$(printf '%s' "$cm_json" | jq -r '
                .items[] | select(.metadata.name == "platform-release-info") |
                "\(.data.PLATFORM_NAME // "")\t\(.data.PLATFORM_VERSION // "")\t\(.data.PLATFORM_URL // "")"
            ' 2>/dev/null | head -1)
            if [[ -n "$plat_info" ]]; then
                IFS=$'\t' read -r p_name p_ver p_url <<< "$plat_info"
                [[ -n "$p_name" ]] && _product="$p_name"
                [[ -n "$p_ver"  ]] && _ver="$p_ver"
                [[ -n "$p_url"  ]] && _iface="$p_url"
            fi

            # Если platform-release-info не найден, пробуем evo.*-release-info
            if [[ "$_product" == "<no data>" ]]; then
                local evo_info
                evo_info=$(printf '%s' "$cm_json" | jq -r '
                    .items[] | select(.metadata.name | test("^evo\\..+-release-info$")) |
                    "\(.data.PLATFORM_NAME // .data.MODULE_NAME // "")\t\(.data.PLATFORM_VERSION // .data.RELEASE_VERSION // "")\t\(.data.PLATFORM_URL // "")"
                ' 2>/dev/null | head -1)
                if [[ -n "$evo_info" ]]; then
                    IFS=$'\t' read -r p_name p_ver p_url <<< "$evo_info"
                    [[ -n "$p_name" ]] && _product="R-Vision EVO Platform (from $p_name)"
                    [[ -n "$p_ver"  ]] && _ver="$p_ver"
                    [[ -n "$p_url"  ]] && _iface="$p_url"
                fi
            fi
        fi
    fi

    # --- 3) Вывод ---
    if [[ "$_product" == "<no data>" ]]; then
        _collect_current_modules
        if (( ${#CURRENT_MODULES[@]} > 0 )); then
            _product="R-Vision EVO Platform"
            _ver="(module versions below)"
            _iface="(see modules)"
        elif (( IS_EVO_NS == 0 )); then
            printf '  %sℹ%s no EVO release info found in this namespace (not an EVO platform namespace?)' "$CYN" "$NC"
            summary_add 2 "release info not found (non-EVO namespace?)"
            return
        else
            warn "release info unavailable (no evoctl result, no platform-release-info CM in $NS)"
            summary_add 2 "release info unavailable"
            return
        fi
    fi

    kv "Product:"   "$_product"
    kv "Version:"   "$_ver"
    kv "Interface:" "$_iface"

    _collect_current_modules
    _print_modules_table
}

# Назначение:
#   Печатает контекстную информацию о namespace: SPACE_ID и NATS max_file_store.
check_context() {
    log_section "CONTEXT"

    # --- SPACE_ID ---
    local space_id
    space_id=$(timeout 5s kubectl get cm -n "$NS" space-controller-extravars \
        -o jsonpath='{.data.SPACE_ID}' 2>/dev/null)
    if [[ -n "$space_id" ]]; then kv "SPACE_ID:" "$space_id"
    else kv "SPACE_ID:" "-"; fi

    # --- NATS max_file_store ---
    local cm_json
    cm_json=$(_k8s_get configmaps)
    [[ -z "$cm_json" ]] && return

    local cms_with_mfs
    cms_with_mfs=$(echo "$cm_json" | jq -r '
        .items[] |
        .metadata.name as $n |
        (.data // {} | to_entries[] | .value) as $v |
        select($v | test("\"max_file_store\"")) |
        "\($n)\t\($v | @base64)"
    ')

    if [[ -z "$cms_with_mfs" ]]; then
        echo
        if (( IS_EVO_NS == 0 )); then
            printf '  %sℹ%s no NATS config found (not an EVO namespace?)\n' "$CYN" "$NC"
        else
            warn "no NATS max_file_store found in any CM"
        fi
        return
    fi

    local parsed="" cm b64cfg cfg mfs_bytes mfs_raw

    while IFS=$'\t' read -r cm b64cfg; do
        [[ -z "$cm" ]] && continue
        cfg=$(echo "$b64cfg" | base64 -d 2>/dev/null)
        mfs_raw=$(printf '%s' "$cfg" \
            | grep -oE '"max_file_store"[[:space:]]*:[[:space:]]*[^,}]+' \
            | head -1 \
            | sed -E 's/^[^:]+:[[:space:]]*//; s/[[:space:]]+$//; s/^"//; s/"$//')
        [[ -z "$mfs_raw" ]] && continue
        mfs_bytes=$(_mfs_to_bytes "$mfs_raw")
        parsed+="${mfs_bytes}"$'\t'"${cm}"$'\t'"${mfs_raw}"$'\n'
    done <<< "$cms_with_mfs"

    parsed=$(printf '%s' "$parsed" | grep -v '^$')

    if [[ -z "$parsed" ]]; then
        echo
        warn "no max_file_store value could be extracted"
        return
    fi

    local sorted
    sorted=$(printf '%s\n' "$parsed" | sort -t$'\t' -k1,1nr -k2,2)

    echo
    printf '  %s\n' "max_file_store:"
    while IFS=$'\t' read -r _b cm mfs_raw; do
        printf '  %-21s %s\n' "  $cm" "$mfs_raw"
    done <<< "$sorted"

    # --- NATS max_payload ---
    local cms_with_payload
    cms_with_payload=$(echo "$cm_json" | jq -r '
        .items[] |
        select(.metadata.name | test("nats-.*-config")) |
        .metadata.name as $n |
        (.data // {} | to_entries[] | .value) as $v |
        select($v | test("\"max_payload\"")) |
        "\($n)\t\($v | @base64)"
    ' 2>/dev/null)

    if [[ -n "$cms_with_payload" ]]; then
        echo
        printf '  %s\n' "max_payload:"
        while IFS=$'\t' read -r cm b64cfg; do
            [[ -z "$cm" ]] && continue
            local cfg payload_raw
            cfg=$(echo "$b64cfg" | base64 -d 2>/dev/null)
            payload_raw=$(printf '%s' "$cfg" \
                | grep -oE '"max_payload"[[:space:]]*:[[:space:]]*[0-9]+' \
                | head -1 \
                | sed -E 's/.*:[[:space:]]*//')
            [[ -z "$payload_raw" ]] && continue
            local payload_mb=$(( payload_raw / 1024 / 1024 ))
            printf '  %-21s %s MB (%s bytes)\n' "  $cm" "$payload_mb" "$payload_raw"
            if (( payload_mb > 8 )); then
                summary_add 1 "NATS $cm max_payload is ${payload_mb}MB (>8MB may impact performance)"
            fi
        done <<< "$cms_with_payload"
    fi

    # --- Проверка mTLS для leaf-нод (NATS) ---
    local nats_space_cfg sm_extravars
    nats_space_cfg=$(printf '%s' "$cm_json" | jq -r '.items[] | select(.metadata.name == "nats-space-config") | .data["nats.conf"] // .data["nats-space.conf"] // empty')
    sm_extravars=$(timeout 5s kubectl get cm -n "$NS" space-manager-extravars -o jsonpath='{.data.NATS_CONFIGURATOR_USE_LEAF_TLS_FOR_SPACES}' 2>/dev/null || true)

    if [[ -n "$nats_space_cfg" && -n "$sm_extravars" ]]; then
        local has_tls=0
        printf '%s' "$nats_space_cfg" | grep -qE 'tls[[:space:]]*\{' && has_tls=1

        if (( has_tls )) && [[ "$sm_extravars" != "true" ]]; then
            warn "mTLS MISMATCH: nats-space-config has 'tls {}' for leaf-nodes, but NATS_CONFIGURATOR_USE_LEAF_TLS_FOR_SPACES is '$sm_extravars'"
            summary_add 0 "mTLS mismatch between nats-space and space-manager (leaf-node will not connect)"
        elif (( ! has_tls )) && [[ "$sm_extravars" == "true" ]]; then
            warn "mTLS MISMATCH: NATS_CONFIGURATOR_USE_LEAF_TLS_FOR_SPACES is 'true', but nats-space-config has no 'tls {}'"
            summary_add 0 "mTLS mismatch between nats-space and space-manager (leaf-node will not connect)"
        else
            printf '  %sℹ%s mTLS leaf-nodes: config and space-manager extravars match (TLS=%s)\n' "$CYN" "$NC" "$sm_extravars"
        fi
    fi
}

# Назначение:
#   Собирает данные о etcd (systemd или external HA):
#     - реальные члены кластера (etcdctl member list);
#     - «желаемые» HA-ноды (DNS-паттерн <prefix>-etcdNN.<domain>);
#     - те, что в wanted, но не в real → помечаются "not joined".
_collect_etcd_info() {
    ETCD_NODES=()
    ETCD_CLUSTER_FOUND=0
    ETCD_HEALTH_OK=0
    ETCDCTL_AVAILABLE=0

    local env_file="/etc/etcd.env"

    # --- 1) Endpoint для etcdctl: из --etcd-servers apiserver ---
    local etcd_servers_raw=""
    etcd_servers_raw=$(ps -ef 2>/dev/null \
        | grep -oE '\-\-etcd-servers=[^ ]+' | head -1 | sed 's/^--etcd-servers=//')
    if [[ -z "$etcd_servers_raw" && -f /etc/kubernetes/manifests/kube-apiserver.yaml ]]; then
        etcd_servers_raw=$(grep -oE '\-\-etcd-servers=[^[:space:]"]+' \
            /etc/kubernetes/manifests/kube-apiserver.yaml 2>/dev/null \
            | head -1 | sed 's/^--etcd-servers=//')
    fi
    if [[ -z "$etcd_servers_raw" && -f "$env_file" ]]; then
        local cl
        cl=$(grep -E '^ETCD_INITIAL_CLUSTER=' "$env_file" | head -1 | cut -d'=' -f2- | tr -d '"')
        if [[ -n "$cl" ]]; then
            etcd_servers_raw=$(printf '%s\n' "$cl" | tr ',' '\n' \
                | sed -E 's/^[^=]+=//; s/:2380$/:2379/' | paste -sd, -)
        fi
    fi
    [[ -z "$etcd_servers_raw" ]] && return
    ETCD_CLUSTER_FOUND=1

    # --- 2) Реальные члены кластера (member list) ---
    local -a real_members=()
    local member_table=""

    local _cacert="" _cert="" _key="" _endpoint="$etcd_servers_raw"

    # 1) Приоритет: /etc/etcd.env (на etcd-нодах)
    if [[ -f "$env_file" ]]; then
        _cacert=$(grep -E '^ETCDCTL_CACERT='    "$env_file" | cut -d= -f2-)
        _cert=$(grep -E '^ETCDCTL_CERT='        "$env_file" | cut -d= -f2-)
        _key=$(grep -E '^ETCDCTL_KEY='          "$env_file" | cut -d= -f2-)
        local _ep
        _ep=$(grep -E '^ETCDCTL_ENDPOINTS='     "$env_file" | cut -d= -f2-)
        [[ -n "$_ep" ]] && _endpoint="$_ep"
    fi

    # 2) Fallback: из kube-apiserver.yaml (на master-ноде, где нет /etc/etcd.env)
    #    kube-apiserver уже общается с etcd по mTLS — значит, certs у него есть.
    local kapi_manifest="/etc/kubernetes/manifests/kube-apiserver.yaml"
    if [[ ( -z "$_cacert" || -z "$_cert" || -z "$_key" ) && -f "$kapi_manifest" ]]; then
        local _ka
        _ka=$(grep -E '^\s*-\s+--etcd-(cafile|certfile|keyfile)=' "$kapi_manifest" 2>/dev/null)
        _cacert=$(printf '%s\n' "$_ka" | grep -- '--etcd-cafile='   | sed -E 's/.*--etcd-cafile=//; s/[[:space:]"]+$//' | head -1)
        _cert=$(  printf '%s\n' "$_ka" | grep -- '--etcd-certfile=' | sed -E 's/.*--etcd-certfile=//; s/[[:space:]"]+$//' | head -1)
        _key=$(   printf '%s\n' "$_ka" | grep -- '--etcd-keyfile='  | sed -E 's/.*--etcd-keyfile=//; s/[[:space:]"]+$//' | head -1)
    fi

    # Обнуление proxy: gRPC-клиент etcdctl 3.5.x ломается за HTTP/2-прокси
    # (error reading server preface: EOF). Действует только на дочерние процессы,
    # системные настройки не меняются.
    local _noproxy_env=(
        HTTPS_PROXY= https_proxy=
        HTTP_PROXY=  http_proxy=
        ALL_PROXY=   all_proxy=
    )

    # 2a) etcdctl (основной путь)
    if command -v etcdctl >/dev/null 2>&1; then
        local cert_args=()
        [[ -n "$_cacert" ]] && cert_args+=(--cacert="$_cacert")
        [[ -n "$_cert"   ]] && cert_args+=(--cert="$_cert")
        [[ -n "$_key"    ]] && cert_args+=(--key="$_key")

        member_table=$(env "${_noproxy_env[@]}" \
            timeout 5s etcdctl --endpoints="$_endpoint" "${cert_args[@]}" \
            member list -w table 2>/dev/null || true)

        local h
        h=$(env "${_noproxy_env[@]}" \
            timeout 5s etcdctl --endpoints="$_endpoint" "${cert_args[@]}" \
            endpoint health 2>&1 || true)
        echo "$h" | grep -q "is healthy" && ETCD_HEALTH_OK=1
    fi

    # 2b) curl-fallback через gRPC-gateway (работает даже если etcdctl сломан/нет)
    if [[ -z "$member_table" ]] \
       && command -v curl >/dev/null 2>&1 \
       && [[ -n "$_cacert" && -n "$_cert" && -n "$_key" ]] \
       && [[ -f "$_cacert" && -f "$_cert" && -f "$_key" ]]; then
        # Берём первый endpoint (для curl хватает одного)
        local _single="${_endpoint%%,*}"
        _single="${_single#"${_single%%[![:space:]]*}"}"

        local json
        json=$(env "${_noproxy_env[@]}" \
            timeout 5s curl -sS \
                --cacert "$_cacert" --cert "$_cert" --key "$_key" \
                -X POST "${_single}/v3/cluster/member/list" \
                -H "Content-Type: application/json" -d "{}" 2>/dev/null || true)

        if [[ -n "$json" ]] && printf '%s' "$json" | jq -e . >/dev/null 2>&1; then
            # Преобразуем JSON → "name\tip\turl" (единый формат для парсинга ниже)
            member_table=$(printf '%s' "$json" | jq -r '
                .members[] | . as $m |
                ($m.clientURLs[0] // "") as $url |
                ($url | sub("https?://"; "") | sub(":.*$"; "")) as $host |
                "\($m.name)\t\($host)\t\($url)"
            ')
        fi

        # Health через /health (HTTP/1.1 endpoint на том же порту)
        if (( ! ETCD_HEALTH_OK )); then
            local hresp
            hresp=$(env "${_noproxy_env[@]}" \
                timeout 3s curl -sS \
                    --cacert "$_cacert" --cert "$_cert" --key "$_key" \
                    "${_single}/health" 2>/dev/null || true)
            if printf '%s' "$hresp" | jq -e '.health == "true"' >/dev/null 2>&1; then
                ETCD_HEALTH_OK=1
            fi
        fi
    fi

    # Флаг «member list получен» (через etcdctl или curl)
    [[ -n "$member_table" ]] && ETCDCTL_AVAILABLE=1

    # Парсинг member_table: два формата — etcdctl -w table (|) и curl (TAB)
    if [[ -n "$member_table" ]]; then
        if printf '%s\n' "$member_table" | head -1 | grep -qE '^[+|│]'; then
            # etcdctl -w table
            while IFS='|' read -r _ _id status name _peer client _rest; do
                name=$(printf '%s' "$name"   | xargs)
                status=$(printf '%s' "$status" | xargs)
                client=$(printf '%s' "$client" | xargs)
                [[ -z "$name" || "$name" == "NAME" || "$status" == "STATUS" ]] && continue
                [[ "$status" != "started" ]] && continue
                local first_client="${client%%,*}"
                local ip="${first_client#https://}"; ip="${ip#http://}"; ip="${ip%%:*}"
                real_members+=("${name}"$'\t'"${ip}"$'\t'"${first_client}")
            done <<< "$member_table"
        else
            # curl: уже "name\tip\turl"
            while IFS=$'\t' read -r name ip url; do
                [[ -z "$name" ]] && continue
                real_members+=("${name}"$'\t'"${ip}"$'\t'"${url}")
            done <<< "$member_table"
        fi
    fi

    # --- 3) «Желаемые» HA-ноды (DNS: <prefix>-etcdNN.<domain>) ---
    local -a wanted_members=()
    local node0 domain0 prefix0

    # Сначала пробуем control-plane (у него в имени "-master"),
    # fallback — первый узел из kubectl get nodes.
    local nodes_json
    nodes_json=$(_k8s_get nodes cluster)
    node0=$(printf '%s\n' "$nodes_json" \
        | jq -r '.items[]
            | select((.metadata.labels["node-role.kubernetes.io/control-plane"] != null)
                  or (.metadata.labels["node-role.kubernetes.io/master"] != null))
            | .metadata.name' \
        | head -1)
    if [[ -z "$node0" ]]; then
        node0=$(printf '%s\n' "$nodes_json" | jq -r '.items[0].metadata.name // empty')
    fi

    if [[ -n "$node0" ]]; then
        domain0="${node0#*.}"
        prefix0="${node0%%-master*}"
        if [[ -z "$prefix0" || "$prefix0" == "$node0" ]]; then
            prefix0="${node0%%-worker*}"
        fi
        if [[ -n "$prefix0" && "$prefix0" != "$node0" ]]; then
            local i name ip
            # seq -w 01 09 — гарантирует "01".."09" (seq -w 1 9 не паддит нулями)
            for i in $(seq -w 01 09); do
                name="${prefix0}-etcd${i}.${domain0}"
                ip=$(getent ahosts "$name" 2>/dev/null | awk 'NR==1{print $1}')
                [[ -z "$ip" ]] && continue
                wanted_members+=("${name}"$'\t'"${ip}"$'\t'"https://${name}:2379")
            done
        fi
    fi

    # --- 4) Объединение: real как "member" + wanted-not-in-real как "configured"/"not joined" ---
    local entry w_name w_ip w_url _rn _rip _rup found

    for entry in "${real_members[@]}"; do
        [[ -z "$entry" ]] && continue
        ETCD_NODES+=("${entry}"$'\t'"member")
    done

    # Если member list недоступен — не знаем, присоединена ли нода.
    # Ставим "configured" (вместо "not joined"), чтобы не врать.
    local default_status="not joined"
    (( ! ETCDCTL_AVAILABLE )) && default_status="configured"

    for entry in "${wanted_members[@]}"; do
        IFS=$'\t' read -r w_name w_ip w_url <<< "$entry"
        found=0

        for _entry in "${real_members[@]}"; do
            [[ -z "$_entry" ]] && continue
            IFS=$'\t' read -r _rn _rip _rup <<< "$_entry"
            [[ "$_rip" == "$w_ip" ]] && { found=1; break; }
        done

        if (( ! found )); then
            # Проверяем, слушает ли нода порт 2379. Если нет — она просто не настроена как etcd.
            if ! timeout 2 bash -c "echo > /dev/tcp/${w_ip}/2379" 2>/dev/null; then
                ETCD_NODES+=("${w_name}"$'\t'"${w_ip}"$'\t'"${w_url}"$'\t'"configured")
            else
                ETCD_NODES+=("${w_name}"$'\t'"${w_ip}"$'\t'"${w_url}"$'\t'"${default_status}")
            fi
        fi
    done

    # --- 5) Fallback: если ничего не нашли ---
    if (( ${#ETCD_NODES[@]} == 0 )); then
        local ep host ip
        local IFS=','
        for ep in $etcd_servers_raw; do
            [[ -z "$ep" ]] && continue
            host="${ep#https://}"; host="${host#http://}"; host="${host%%:*}"
            if [[ "$host" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
                ip="$host"
            else
                ip=$(getent ahosts "$host" 2>/dev/null | awk 'NR==1{print $1}')
                [[ -z "$ip" ]] && ip="$host"
            fi
            ETCD_NODES+=("${host}"$'\t'"${ip}"$'\t'"${ep}"$'\t'"member")
        done
        unset IFS
    fi
}

# Назначение:
#   Собирает данные о внешних узлах (вне K8s), вынесенных из кластера:
#   PostgreSQL, ClickHouse, k0s-сателлиты, Ingress и т.д.
# Примечание:
#   Использует 2 стратегии:
#     1) DNS-heuristic: вычисляет префикс и домен из имён K8s-нод и ищет паттерны *-db01, *-clickhouse01, *-satellite01;
#     2) Endpoints fallback: смотрит IP в сервисах postgresql/clickhouse, и если их нет среди K8s-нод — резолвит их.
_collect_external_infra_nodes() {
    EXTERNAL_INFRA_NODES=()
    local nodes_json k8s_ips
    nodes_json=$(_k8s_get nodes cluster)
    k8s_ips=$(printf '%s\n' "$nodes_json" \
        | jq -r '.items[]?.status.addresses[]? | select(.type=="InternalIP") | .address')

    # 1) Поиск по DNS-паттерну (выводим из имени первого узла)
    local node0 domain prefix
    node0=$(printf '%s\n' "$nodes_json" | jq -r '.items[0].metadata.name // empty')
    if [[ -n "$node0" ]]; then
        domain="${node0#*.}"
        prefix="${node0%%-master*}"
        [[ -z "$prefix" || "$prefix" == "$node0" ]] && prefix="${node0%%-worker*}"

        if [[ -n "$prefix" && "$prefix" != "$node0" ]]; then
            local roles=("postgresql" "postgres" "db" "clickhouse" "satellite" "k0s")
            local i name ip role
            for i in $(seq -w 01 09); do
                for role in "${roles[@]}"; do
                    name="${prefix}-${role}${i}.${domain}"
                    ip=$(getent ahosts "$name" 2>/dev/null | awk 'NR==1{print $1}')
                    [[ -z "$ip" ]] && continue
                    
                    if ! echo "$k8s_ips" | grep -qx "$ip"; then
                        EXTERNAL_INFRA_NODES+=("${name}"$'\t'"${ip}"$'\t'"${role}")
                    fi
                done
            done
        fi
    fi

    # 2) Поиск через Endpoints (на случай других имён или если DNS не резолвит)
    local endpoints_json pg_ips ch_ips all_ext_ips all_pod_ips
    endpoints_json=$(_k8s_get endpoints)

    # Собираем все IP подов в кластере, чтобы не спутать их с внешними нодами
    local _ips_key="cluster:pod_ips:all"
    if [[ -z "${_K8S_CACHE[$_ips_key]:-}" ]]; then
        _K8S_CACHE["$_ips_key"]=$(kubectl get pods -A \
            -o jsonpath='{range .items[*]}{.status.podIP}{"\n"}{end}' 2>/dev/null \
            | grep -v '^$' | sort -u)
    fi
    all_pod_ips="${_K8S_CACHE[$_ips_key]}"

    pg_ips=$(printf '%s\n' "$endpoints_json" | jq -r '.items[] | select(.metadata.name | test("^(postgresql|postgres|pg)$")) | .subsets[]?.addresses[]?.ip' | sort -u)
    ch_ips=$(printf '%s\n' "$endpoints_json" | jq -r '.items[] | select(.metadata.name | test("clickhouse|^ch-")) | .subsets[]?.addresses[]?.ip' | sort -u)

    all_ext_ips=$(printf '%s\n%s\n' "$pg_ips" "$ch_ips" | grep -v '^$' | sort -u)
    local host role
    for ip in $all_ext_ips; do
        # Проверяем, что IP не принадлежит нодам K8s и не является Pod IP внутри кластера
        if ! echo "$k8s_ips" | grep -qx "$ip" && ! echo "$all_pod_ips" | grep -qx "$ip"; then
            # Проверяем, нет ли уже в списке
            if ! printf '%s\n' "${EXTERNAL_INFRA_NODES[@]}" | grep -q "$ip"; then
                host=$(getent hosts "$ip" 2>/dev/null | awk '{print $2}' | head -1)
                [[ -z "$host" ]] && host="<unknown>"
                if echo "$pg_ips" | grep -qx "$ip"; then role="PostgreSQL";
                elif echo "$ch_ips" | grep -qx "$ip"; then role="ClickHouse";
                else role="External Service"; fi
                EXTERNAL_INFRA_NODES+=("${host}"$'\t'"${ip}"$'\t'"${role}")
            fi
        fi
    done
}

# Назначение:
#   Проверяет состояние узлов, выводит таблицу с метриками, taints и сгруппированную внешнюю инфраструктуру.
check_nodes() {
    _start_timer
    log_section_heavy "NODES"

    _collect_etcd_info
    _collect_external_infra_nodes

    local nodes_json
    nodes_json=$(_k8s_get nodes cluster)
    [[ "$nodes_json" == "{}" ]] && { err "cannot list nodes"; return; }

    local total ready not_ready
    total=$(echo "$nodes_json" | jq '.items | length')
    ready=$(echo "$nodes_json" | jq '[.items[] | select(any(.status.conditions[]; .type=="Ready" and .status=="True"))] | length')
    not_ready=$(( total - ready ))

    if (( not_ready > 0 )); then
        err "Ready: $ready / NotReady: $not_ready"
        summary_add 0 "$not_ready node(s) NotReady"
    else
        ok "Ready: $ready / $total"
    fi

    # --- Сбор метрик CPU/MEM ---
    local top_raw
    top_raw=$(kubectl top nodes --no-headers 2>/dev/null || true)
    declare -A NODE_TOP=()
    if [[ -n "$top_raw" ]]; then
        local _name _cpu _cpu_pct _mem _mem_pct
        while read -r _name _cpu _cpu_pct _mem _mem_pct; do
            [[ -z "$_name" ]] && continue
            local _cpu_pct_padded _mem_pct_padded
            _cpu_pct_padded=$(printf "%3s" "$_cpu_pct")
            _mem_pct_padded=$(printf "%3s" "$_mem_pct")
            NODE_TOP["$_name"]="${_cpu} (${_cpu_pct_padded})|${_mem} (${_mem_pct_padded})"
        done <<< "$top_raw"
    fi

    # --- Парсинг узлов и ролей ---
    local node_data
    node_data=$(echo "$nodes_json" | jq -r '
        .items[] |
        .metadata.name as $name |
        (
          if .metadata.labels["node-role.kubernetes.io/control-plane"] then "control-plane"
          elif .metadata.labels["node-role.kubernetes.io/master"] then "control-plane"
          elif .metadata.labels["role"] then .metadata.labels["role"]
          elif .metadata.labels["node-role.kubernetes.io/worker"] then "worker"
          else "worker" end
        ) as $role |
        "\($name)\t\($role)"
    ')

    # Вычисление ширины колонок
    local w_name=20 w_role=10 w_cpu=13 w_mem=15
    local full_name role short_name
    while IFS=$'\t' read -r full_name role; do
        [[ -z "$full_name" ]] && continue
        short_name="${full_name%%.*}"
        (( ${#short_name} > w_name )) && w_name=${#short_name}
        (( ${#role} > w_role )) && w_role=${#role}
    done <<< "$node_data"
    
    # Небольшой отступ для красоты
    (( w_name += 3 ))
    (( w_role += 2 ))

    # Вывод таблицы NODES
    echo
    printf '  %-*s  %-*s  %-*s  %-*s\n' \
        "$w_name" "NAME" \
        "$w_role" "ROLE" \
        "$w_cpu" "  CPU" \
        "$w_mem" "  MEMORY"

    local top_info cpu_info mem_info
    while IFS=$'\t' read -r full_name role; do
        [[ -z "$full_name" ]] && continue
        short_name="${full_name%%.*}"
        top_info="${NODE_TOP[$full_name]:--|-}"
        cpu_info="${top_info%%|*}"
        mem_info="${top_info##*|}"
        printf '  %-*s  %-*s  %*s  %*s\n' \
            "$w_name" "$short_name" \
            "$w_role" "$role" \
            "$w_cpu" "$cpu_info" \
            "$w_mem" "$mem_info"
    done <<< "$node_data"

    # --- Taints ---
    local taint_data
    taint_data=$(echo "$nodes_json" | jq -r '
        .items[] |
        .metadata.name as $name |
        (.spec.taints // []) | map(
            if .value then "\(.key)=\(.value):\(.effect)" else "\(.key):\(.effect)" end
        ) | join(",") as $t |
        select($t != "") |
        "\($name)\t\($t)"
    ')

    if [[ -n "$taint_data" ]]; then
        echo
        echo "  TAINTS (only nodes with taints):"
        local w_tname=20
        while IFS=$'\t' read -r full_name _; do
            [[ -z "$full_name" ]] && continue
            short_name="${full_name%%.*}"
            (( ${#short_name} > w_tname )) && w_tname=${#short_name}
        done <<< "$taint_data"
        
        while IFS=$'\t' read -r full_name taints; do
            [[ -z "$full_name" ]] && continue
            short_name="${full_name%%.*}"
            printf '  %-*s  %s\n' "$w_tname" "$short_name" "$taints"
        done <<< "$taint_data"
    fi

    # --- External Infrastructure ---
    if (( ETCD_CLUSTER_FOUND )) || (( ${#EXTERNAL_INFRA_NODES[@]} > 0 )); then
        log_section_heavy "EXTERNAL INFRASTRUCTURE"
    fi

    # Вычисляем ОБЩУЮ ширину имени для всех блоков (etcd, db, satellites)
    local global_ext_len=20
    local entry name ip url status db_role
    for entry in "${ETCD_NODES[@]}"; do
        IFS=$'\t' read -r name ip url status <<< "$entry"
        [[ -z "$name" ]] && continue
        short_name="${name%%.*}"
        (( ${#short_name} > global_ext_len )) && global_ext_len=${#short_name}
    done
    for entry in "${EXTERNAL_INFRA_NODES[@]}"; do
        IFS=$'\t' read -r name ip db_role <<< "$entry"
        [[ -z "$name" ]] && continue
        short_name="${name%%.*}"
        (( ${#short_name} > global_ext_len )) && global_ext_len=${#short_name}
    done

    # --- etcd cluster ---
    if (( ETCD_CLUSTER_FOUND )); then
        echo "  etcd cluster:"
        local etcd_joined=0 etcd_configured=0 etcd_total=${#ETCD_NODES[@]}
        local _e _st
        for _e in "${ETCD_NODES[@]}"; do
            IFS=$'\t' read -r _ _ _ _st <<< "$_e"
            if [[ "$_st" == "member" ]]; then
                etcd_joined=$(( etcd_joined + 1 ))
            elif [[ "$_st" == "configured" ]]; then
                etcd_configured=$(( etcd_configured + 1 ))
            fi
        done

        # Проверяем, все ли не-member ноды имеют статус "configured"
        local all_non_members_configured=1
        for _e in "${ETCD_NODES[@]}"; do
            IFS=$'\t' read -r _ _ _ _st <<< "$_e"
            if [[ "$_st" != "member" && "$_st" != "configured" ]]; then
                all_non_members_configured=0
                break
            fi
        done

        if (( ! ETCDCTL_AVAILABLE )); then
            printf '    %sℹ%s members joined:  %d configured (HA status unknown)' "$CYN" "$NC" "$etcd_total"
        elif (( etcd_joined == 1 && all_non_members_configured == 1 )); then
            printf '    %sℹ%s members joined:  1 (Single-Node, other nodes are not configured)\n' "$CYN" "$NC"
        elif (( etcd_joined == etcd_total )); then
            printf '    %s✔ members joined:  %d/%d%s' "$GRN" "$etcd_joined" "$etcd_total" "$NC"
        else
            printf '    %s⚠ members joined:  %d/%d — HA degraded%s' "$YEL" "$etcd_joined" "$etcd_total" "$NC"
            summary_add 0 "etcd: only ${etcd_joined}/${etcd_total} node(s) joined (HA broken)"
        fi

        if (( ETCD_HEALTH_OK )); then
            printf '    %s✔ endpoint health: OK%s\n' "$GRN" "$NC"
        elif command -v etcdctl >/dev/null 2>&1; then
            printf '    %s⚠ endpoint health: FAILED%s\n' "$YEL" "$NC"
            summary_add 1 "etcdctl endpoint health check failed"
        fi

        echo
        local k8s_ip_map
        k8s_ip_map=$(echo "$nodes_json" | jq -r '
            .items[] as $n |
            ($n.status.addresses[]? | select(.type=="InternalIP") | .address) as $ip |
            "\($ip)\t\($n.metadata.name)"
        ' | sort -u)

        local k8s_name where
        for entry in "${ETCD_NODES[@]}"; do
            IFS=$'\t' read -r name ip url status <<< "$entry"
            short_name="${name%%.*}"

            k8s_name=$(printf '%s\n' "$k8s_ip_map" | awk -F'\t' -v ip="$ip" '$1==ip {print $2; exit}')
            if [[ -n "$k8s_name" ]]; then
                local short_k8s="${k8s_name%%.*}"
                short_k8s=$(echo "$short_k8s" | sed -E 's/^platform-release-[0-9]+-//')
                where="member, co-located @ ${short_k8s}"
            else
                where="member, external"
            fi

            case "$status" in
                member)
                    printf '    %s✔ %-*s  %-15s  %s%s\n' "$GRN" "$global_ext_len" "$short_name" "$ip" "$where" "$NC" ;;
                configured)
                    printf '    %sℹ%s %-*s  %-15s  [configured; not verified]\n' "$CYN" "$NC" "$global_ext_len" "$short_name" "$ip" ;;
                *)
                    printf '    %s⚠ %-*s  %-15s  [NOT JOINED]%s\n' "$YEL" "$global_ext_len" "$short_name" "$ip" "$NC" ;;
            esac
        done
    fi

    # --- Databases & Satellites ---
    if (( ${#EXTERNAL_INFRA_NODES[@]} > 0 )); then
        local db_list="" sat_list=""
        for entry in "${EXTERNAL_INFRA_NODES[@]}"; do
            IFS=$'\t' read -r name ip db_role <<< "$entry"
            short_name="${name%%.*}"
            case "$db_role" in
                db|postgresql|postgres|*[Pp]ostgre*) db_list+="${short_name}"$'\t'"${ip}"$'\t'"postgresql"$'\n' ;;
                clickhouse|*[Cc]lickhouse*) db_list+="${short_name}"$'\t'"${ip}"$'\t'"clickhouse"$'\n' ;;
                satellite|k0s|*[Ss]atellite*|*[Kk]0s*) sat_list+="${short_name}"$'\t'"${ip}"$'\t'"k0s"$'\n' ;;
            esac
        done

        if [[ -n "$db_list" ]]; then
            echo
            echo "  Databases:"
            local n i r
            while IFS=$'\t' read -r n i r; do
                [[ -z "$n" ]] && continue
                printf '    %sℹ%s %-*s  %-15s  %s\n' "$CYN" "$NC" "$global_ext_len" "$n" "$i" "$r"
            done <<< "$db_list"
        fi

        if [[ -n "$sat_list" ]]; then
            echo
            echo "  Satellites:"
            local n i r
            while IFS=$'\t' read -r n i r; do
                [[ -z "$n" ]] && continue
                printf '    %sℹ%s %-*s  %-15s  %s\n' "$CYN" "$NC" "$global_ext_len" "$n" "$i" "$r"
            done <<< "$sat_list"
        fi
    fi

    _end_timer
}

# Назначение:
#   Проверяет наличие критичных ClusterRoleBinding для системных сервисов.
#   Предотвращает бесконечные циклы рестартов из-за 403 (на примере space-controller).
check_rbac() {
    log_section "RBAC (Critical Cluster Roles)"

    local issues=0
    local found_sa=0
    local svc verb res
    for svc in space-controller vector-daemon; do
        kubectl get sa -n "$NS" "$svc" >/dev/null 2>&1 || continue
        found_sa=1

        local checks=()
        case "$svc" in
            space-controller)
                # space-controller работает со Space CRD; nodes/proxy ему нужны
                # только для метрик — если RBAC нет, это не блокирует работу.
                checks=("list nodes" "get nodes/proxy")
                ;;
            vector-daemon)
                # vector-daemon читает nodes/pods/namespaces на cluster scope —
                # без этого он будет вечно ретраить watch и спамить 403.
                checks=("list nodes" "get nodes/proxy" "list pods" "list namespaces")
                ;;
            *)
                continue
                ;;
        esac

        local forbidden=()
        for c in "${checks[@]}"; do
            # shellcheck disable=SC2086  # $c специально сплитится на verb и resource
            verb="${c%% *}"
            res="${c#* }"
            if ! kubectl auth can-i "$verb" "$res" \
                    --as="system:serviceaccount:${NS}:${svc}" >/dev/null 2>&1; then
                forbidden+=("$c")
            fi
        done

        if (( ${#forbidden[@]} > 0 )); then
            err "SA $svc missing RBAC: ${forbidden[*]}"
            summary_add 0 "RBAC: SA $svc cannot: ${forbidden[*]}"
            issues=$(( issues + 1 ))
        fi
    done

    if (( found_sa == 0 )); then
        printf '  %sℹ%s no critical SAs (space-controller, vector-daemon) in this namespace, skipping\n' "$CYN" "$NC"
    elif (( issues == 0 )); then
        ok "critical SA cluster roles are present"
    fi
}

# Назначение:
#   Печатает сводку по подам: число app-подов, распределение по фазам,
#   суммарный restartCount и топ-1 рестартящий контейнер с rate/last.
# Вход:
#   $1 — JSON-вывод `kubectl get pods -o json`.
_pods_summary() {
    local pods_json="$1"
    local app_pods_json
    app_pods_json=$(echo "$pods_json" | jq '{items: [.items[] | select((.metadata.ownerReferences // [] | map(.kind) | any(. == "Job" or . == "CronJob")) | not)]}')

    local total_app
    total_app=$(echo "$app_pods_json" | jq '.items | length')
    kv "Total app pods" "$total_app"

    echo "$app_pods_json" | jq -r '
        .items[].status |
        if .reason == "Evicted" then "Evicted"
        else (.phase // "Unknown") end
    ' | sort | uniq -c | awk '{printf "  %-21s %s\n", $2, $1}'

    local total_restarts
    total_restarts=$(echo "$app_pods_json" | jq "[.items[] | ${_JQ_CS}[]?.restartCount // 0] | add // 0")

    local top_restart_line
    top_restart_line=$(echo "$app_pods_json" | jq -r "
        (now | floor) as \$now |
        [.items[] |
         .metadata.creationTimestamp as \$ct |
         (try (\$ct | fromdateiso8601) catch 0) as \$ct_epoch |
         (\$now - \$ct_epoch) as \$age |
         .metadata.name as \$p |
         ${_JQ_CS}[]? |
         {pod: \$p, ctr: .name, rc: (.restartCount // 0), age: \$age,
          last_ts: (.lastState.terminated.finishedAt // \"\")}] |
        sort_by(-.rc) | first | select(.rc > 0) |
        \"\(.pod)\t\(.ctr)\t\(.rc)\t\(.age)\t\(.last_ts)\"
    ")

    if (( total_restarts >= RESTARTS_CRIT_TOTAL )); then
        printf '  %s%-21s %s%s\n' "$RED" "Total restarts" "$total_restarts" "$NC"
        summary_add 0 "total restarts: $total_restarts (>= $RESTARTS_CRIT_TOTAL)"
    elif (( total_restarts >= RESTARTS_WARN_TOTAL )); then
        printf '  %s%-21s %s%s\n' "$YEL" "Total restarts" "$total_restarts" "$NC"
        summary_add 1 "total restarts: $total_restarts"
    else
        kv "Total restarts" "$total_restarts"
    fi

    if [[ -n "$top_restart_line" ]]; then
        local top_pod top_ctr top_rc top_age top_last_ts
        IFS=$'\t' read -r top_pod top_ctr top_rc top_age top_last_ts <<< "$top_restart_line"
        if (( top_rc >= RESTARTS_WARN_TOTAL )); then
            local rate_last; rate_last=$(_rate_and_last "$top_rc" "$top_age" "$top_last_ts")
            local rate_suffix=""
            [[ -n "$rate_last" ]] && rate_suffix=", $rate_last"
            printf '  %s%-21s %s/%s (%s%s)%s\n' \
                "$YEL" "Top restart" "$(_shorten_pod_name "$top_pod")" "$(_shorten_pod_name "$top_ctr")" "$top_rc" "$rate_suffix" "$NC"
            if (( top_rc >= RESTARTS_CRIT_TOTAL )); then
                summary_add 0 "top restart offender: $(_shorten_pod_name "$top_pod") (${top_rc} restarts)"
            else
                summary_add 1 "top restart offender: $(_shorten_pod_name "$top_pod") (${top_rc} restarts)"
            fi
        fi
    fi
}

# Назначение:
#   Выводит поды не в Running/Succeeded (причина, owner, age) и зависшие Terminating.
# Вход:
#   $1 — JSON-вывод `kubectl get pods -o json`.
# Примечание:
#   Для Pending подтягивает причину из FailedScheduling-события;
#   пополняет SUMMARY (Pending / Failed / Terminating).
_pods_bad_states() {
    local pods_json="$1"
    local events_json
    events_json=$(_k8s_get events)
    local bad
    bad=$(echo "$pods_json" | jq -r "
        .items[] |
        select(
            (.status.phase != \"Running\" and .status.phase != \"Succeeded\")
            or any(
                ${_JQ_CS}[]?;
                .state.waiting.reason == \"CrashLoopBackOff\"
            )
        ) |
        select((.status.reason // \"\") != \"Evicted\") |
        ${_JQ_CS} as \$cs |
        ( (\$cs | map(select(.state.terminated.reason != null) | .state.terminated.reason) | first)
          // ( \$cs | map(select(.state.waiting.reason != null) | .state.waiting.reason) | first)
          // .status.reason
          // (.status.message | if . == null then null else (.[0:120]) end)
          // \"-\"
        ) as \$reason |
        ((\$cs | map(
              ((.state.terminated // .lastState.terminated) // empty) as \$t |
              if \$t then \"\(\$t.reason // \"?\")/exit=\(\$t.exitCode // \"?\")\" else empty end
          ) | first) // \"\") as \$term |
        ((.metadata.ownerReferences // []) | map(select(.kind == \"Job\" or .kind == \"CronJob\") |
            \"\(.kind)/\(.name)\") | join(\",\")) as \$owner |
        \"\(.metadata.name)\u001f\(.status.phase)\u001f\(\$reason)\u001f\(\$term)\u001f\(\$owner)\u001f\(.metadata.creationTimestamp)\"
    ")

    if [[ -n "$bad" ]]; then
        _print_sub_section "Pods not in Running/Succeeded:"
        local pending_count=0 failed_count=0 failed_job_count=0 failed_mount_count=0
        local now_epoch; now_epoch=$(date +%s)
        local max_bad_name=20

        # pre-calc width
        while IFS=$'\x1f' read -r _pod _ _ _ _ _; do
            [[ -z "$_pod" ]] && continue
            local _bn
            _bn="$(_shorten_pod_name "$_pod")"
            (( ${#_bn} > max_bad_name )) && max_bad_name=${#_bn}
        done <<< "$bad"

        while IFS=$'\x1f' read -r pod phase reason term owner created || [[ -n "${pod:-}" ]]; do
            [[ -z "${pod:-}" ]] && continue

            local age="-"
            if [[ -n "$created" && "$created" != "null" ]]; then
                local c_epoch age_sec
                c_epoch=$(date -d "$created" +%s 2>/dev/null || echo 0)
                if (( c_epoch > 0 )); then
                    age_sec=$(( now_epoch - c_epoch ))
                    if   (( age_sec >= 86400 )); then age="$(( age_sec / 86400 ))d"
                    elif (( age_sec >= 3600  )); then age="$(( age_sec / 3600 ))h"
                    elif (( age_sec >= 60    )); then age="$(( age_sec / 60 ))m"
                    else                              age="${age_sec}s"
                    fi
                fi
            fi

            if [[ "$phase" == "Pending" || "$phase" == "Failed" ]]; then
                # Проверяем события на FailedMount с отсутствующим CM/Secret
                local mount_err
                mount_err=$(printf '%s\n' "$events_json" | jq -r --arg p "$pod" '
                    .items[] | select(.involvedObject.name == $p and .reason == "FailedMount") | .message
                ' 2>/dev/null | grep -iE 'configmap "[^"]+" not found|secret "[^"]+" not found' | head -1)

                if [[ -n "$mount_err" ]]; then
                    failed_mount_count=$(( failed_mount_count + 1 ))
                    printf '  %s✖ %-*s phase=%-7s age=%-3s reason=FailedMount%s\n' \
                        "$RED" "$max_bad_name" "$(_shorten_pod_name "$pod")" "$phase" "$age" "$NC"
                    printf '    %sℹ%s Hint: Orphaned workload? The required ConfigMap/Secret is missing. Check if the owning Helm release or operator was deleted.\n' "$CYN" "$NC"
                    printf '    %sℹ%s Message: %s\n' "$CYN" "$NC" "$(echo "$mount_err" | cut -c1-150)..."
                    continue
                fi

                if [[ "$phase" == "Pending" ]]; then
                    pending_count=$(( pending_count + 1 ))
                    local sched_reason
                    sched_reason=$(_get_pod_scheduling_reason "$pod")
                    if [[ -n "$sched_reason" ]]; then
                        local extra_p=""; [[ -n "$owner" ]] && extra_p+=" owner=$owner"
                        printf '  %s✖ %-*s phase=%-7s age=%-3s reason=%-22s%s%s\n' \
                            "$RED" "$max_bad_name" "$(_shorten_pod_name "$pod")" "$phase" "$age" "$sched_reason" "${extra_p# }" "$NC"
                        if [[ "$pod" =~ -[0-9]+$ ]] \
                           && [[ "$sched_reason" == *"node affinity"* ]] \
                           && [[ "$sched_reason" == *"Insufficient cpu"* ]]; then
                            printf '    %sℹ%s Hint: StatefulSet is pinned to a specific node by its PVC (node affinity).\n' "$CYN" "$NC"
                            printf '    %sℹ%s       That node lacks allocatable CPU. Options:\n' "$CYN" "$NC"
                            printf '    %sℹ%s         1) Reduce requests.cpu for this pod (keep limits high) — kubectl set resources sts/%s --requests=cpu=<lower>\n' "$CYN" "$NC" "${pod%-*}"
                            printf '    %sℹ%s         2) Free CPU on the target node (delete/migrate non-critical pods there).\n' "$CYN" "$NC"
                            printf '    %sℹ%s         3) If acceptable: delete PVC + pod to let the STS reschedule on a free node (data loss!).\n' "$CYN" "$NC"
                        fi
                        continue
                    fi
                fi
            fi

            if [[ "$phase" == "Failed" ]]; then
                failed_count=$(( failed_count + 1 ))
                [[ "$owner" == *"Job/"* || "$owner" == *"CronJob/"* ]] && failed_job_count=$(( failed_job_count + 1 ))
            fi

            local extra=""
            [[ -n "$term" && "$term" != "-" ]] && extra+=" lastTerm=$term"
            [[ -n "$owner" ]] && extra+=" owner=$owner"
            printf '  %s✖ %-*s phase=%-7s age=%-3s reason=%-22s%s%s\n' \
                "$RED" "$max_bad_name" "$(_shorten_pod_name "$pod")" "$phase" "$age" "$reason" "$extra" "$NC"
        done <<< "$bad"

        (( pending_count > 0 ))      && summary_add 0 "$pending_count pod(s) in Pending"
        (( failed_count > 0 ))       && summary_add 0 "$failed_count pod(s) in Failed phase"
        (( failed_job_count > 0 ))   && summary_add 1 "$failed_job_count failed pod(s) owned by Job/CronJob"
        (( failed_mount_count > 0 )) && summary_add 0 "$failed_mount_count pod(s) stuck in FailedMount (missing ConfigMap/Secret — orphaned workload?)"
    fi

    # --- Terminating ---
    local terminating
    terminating=$(echo "$pods_json" | jq -r '.items[] | select(.metadata.deletionTimestamp != null) | .metadata.name')
    if [[ -n "$terminating" ]]; then
        _print_sub_section "Terminating pods:"
        local term_count=0
        while IFS= read -r pod; do
            [[ -z "$pod" ]] && continue
            echo "    ⏳ $(_shorten_pod_name "$pod")"
            term_count=$(( term_count + 1 ))
        done <<< "$terminating"
        summary_add 1 "$term_count pod(s) stuck in Terminating"
    fi
}

# Назначение:
#   Выводит контейнеры с тревожными и доброкачественными рестартами,
#   разделяя свежие (<= RESTART_RECENT_HOURS) и исторические.
# Вход:
#   $1 — JSON-вывод `kubectl get pods -o json`.
_pods_restarts() {
    local pods_json="$1"
    local restart_skip="${RESTART_SKIP_PATTERN:-$RESOURCES_SKIP_PATTERN}"
    local min_rc="$CONCERNING_RESTARTS_MIN"
    local concerning_restarts benign_restarts

    concerning_restarts=$(_get_restarts_by_kind "$pods_json" "concerning" "$restart_skip" "$min_rc")
    benign_restarts=$(_get_restarts_by_kind "$pods_json" "benign" "$restart_skip" "$min_rc")

    local single_restarts
    single_restarts=$(echo "$pods_json" | jq -r --argjson min "$min_rc" "
        [.items[] | .metadata.name as \$p |
         ${_JQ_CS}[] |
         select(.restartCount > 0 and .restartCount < \$min) |
         select(.state.waiting.reason != \"CrashLoopBackOff\") |
         select((.lastState.terminated.exitCode // 0) as \$e | \$e != 0 and \$e != 143)] | length
    ")

    if [[ -n "$concerning_restarts" ]]; then
        _print_sub_section "Containers with concerning restarts:"
        local concerning_count=0
        local recent_count=0
        while IFS=$'\t' read -r pod ctr rc reason exit state age last_ts; do
            [[ -z "$pod" ]] && continue
            concerning_count=$(( concerning_count + 1 ))
            local _is_old=0
            if [[ -n "$last_ts" ]]; then
                local _lt _diff
                _lt=$(date -d "$last_ts" +%s 2>/dev/null || echo 0)
                if (( _lt > 0 )); then
                    _diff=$(( $(date +%s) - _lt ))
                    (( _diff > RESTART_RECENT_HOURS * 3600 )) && _is_old=1
                fi
            fi
            if (( _is_old )); then
                printf '  %sℹ%s %s/%s  restarts=%-6s  lastReason=%-16s  exit=%-4s  %s (historical)\n' \
                    "$CYN" "$NC" "$(_shorten_pod_name "$pod")" "$(_shorten_pod_name "$ctr")" \
                    "$rc" "$reason" "$exit" "$(_rate_and_last "$rc" "$age" "$last_ts")"
            else
                printf '  %s⚠ %s/%s  restarts=%-6s  lastReason=%-16s  exit=%-4s  state=%-18s  %s\n' \
                    "$YEL" "$(_shorten_pod_name "$pod")" "$(_shorten_pod_name "$ctr")" \
                    "$rc" "$reason" "$exit" "$state" "$(_rate_and_last "$rc" "$age" "$last_ts")"
                recent_count=$(( recent_count + 1 ))
            fi
        done <<< "$concerning_restarts"

        # Свежих нет, но исторические есть — info, не critical
        if (( concerning_count > 0 && recent_count == 0 )); then
            printf '  %sℹ%s %s historical concerning restart(s), none recent (<%sh)%s\n' \
                "$CYN" "$NC" "$concerning_count" "$RESTART_RECENT_HOURS" "$NC"
        fi
        if (( recent_count > 0 )); then
            summary_add 0 "$recent_count container(s) with recent restarts (of $concerning_count total)"
        fi
    fi

    # --- Unknown restarts (no lastState) ---
    local unknown_restarts_list
    unknown_restarts_list=$(echo "$pods_json" | jq -r --arg skip "$restart_skip" --argjson min "$min_rc" "
        .items[] | .metadata.name as \$p |
        ${_JQ_CS}[] |
        select(.restartCount >= \$min) |
        select(.name | test(\$skip) | not) |
        select(.state.waiting.reason != \"CrashLoopBackOff\") |
        select(.lastState.terminated == null) |
        \"\(\$p)\t\(.name)\t\(.restartCount)\"
    ")
    if [[ -n "$unknown_restarts_list" ]]; then
        _print_sub_section "Containers with restarts but no lastState (kubelet/node restart?):"
        while IFS=$'\t' read -r pod ctr rc; do
            [[ -z "$pod" ]] && continue
            printf '  %sℹ%s %s/%s  restarts=%s\n' "$CYN" "$NC" "$(_shorten_pod_name "$pod")" "$(_shorten_pod_name "$ctr")" "$rc"
        done <<< "$unknown_restarts_list"
    fi

    if [[ -n "$benign_restarts" ]]; then
        _print_sub_section "Containers with graceful restarts (exit 0/143):"
        local benign_suspicious=0
        while IFS=$'\t' read -r pod ctr rc reason exit _state _age _last_ts; do
            [[ -z "$pod" ]] && continue
            local mark="ℹ" mark_color="$CYN"
            if (( rc >= RESTARTS_WARN_TOTAL )); then mark="⚠"; mark_color="$YEL"; benign_suspicious=$(( benign_suspicious + 1 )); fi
            printf '  %s%s %s/%s  restarts=%-6s  lastReason=%-16s  exit=%-4s%s\n' \
                "$mark_color" "$mark" "$(_shorten_pod_name "$pod")" "$(_shorten_pod_name "$ctr")" "$rc" "$reason" "$exit" "$NC"
        done <<< "$benign_restarts"
        (( benign_suspicious > 0 )) && summary_add 1 "$benign_suspicious graceful container(s) with >= $RESTARTS_WARN_TOTAL restarts"
    fi

    (( single_restarts > 0 )) && printf '  %sℹ%s %s container(s) with single restart (< %s) suppressed\n' "$CYN" "$NC" "$single_restarts" "$min_rc"
}

# Назначение:
#   Выводит контейнеры в CrashLoopBackOff; для DaemonSet/StatefulSet группирует
#   по owner и даёт подсказку при конфликте host-порта ("address already in use").
# Вход:
#   $1 — JSON-вывод `kubectl get pods -o json`.
_pods_crashloop() {
    local pods_json="$1"
    local clo
    clo=$(echo "$pods_json" | jq -r "
        .items[] | .metadata.name as \$p |
        ((.metadata.ownerReferences // [])[0].kind // \"\") as \$ok |
        ((.metadata.ownerReferences // [])[0].name // \"\") as \$on |
        ${_JQ_CS}[] | select(.state.waiting.reason == \"CrashLoopBackOff\") |
        . as \$cs |
        ((\$cs.lastState.terminated.message
          // \$cs.state.waiting.message
          // \"\") | gsub(\"[\\n\\r\\t]+\"; \" \") | .[0:120]) as \$msg |
        \"\(\$p)\t\(\$cs.name)\t\(\$ok)\t\(\$on)\t\(\$msg)\"
    ")
    [[ -z "$clo" ]] && return

    _print_sub_section "CrashLoopBackOff:"
    declare -A _group_cnt=() _group_msg=() _group_pods=()
    local count=0
    while IFS=$'\t' read -r pod ctr owner_kind owner_name msg; do
        [[ -z "$pod" ]] && continue
        count=$(( count + 1 ))
        if [[ "$owner_kind" == "DaemonSet" || "$owner_kind" == "StatefulSet" ]]; then
            local key="${owner_kind}/${owner_name}"
            _group_cnt[$key]=$(( ${_group_cnt[$key]:-0} + 1 ))
            _group_pods[$key]+="${pod}"$'\t'"${ctr}"$'\n'
            [[ -z "${_group_msg[$key]:-}" && -n "$msg" ]] && _group_msg[$key]="$msg"
        else
            _print_pod_ctr "✖" "$pod" "$ctr"
        fi
    done <<< "$clo"

    for key in "${!_group_cnt[@]}"; do
        local n=${_group_cnt[$key]}
        if (( n >= 2 )); then
            printf '    %s✖ %s: %s pods CrashLoopBackOff%s\n' "$RED" "$key" "$n" "$NC"
            [[ -n "${_group_msg[$key]:-}" ]] && printf '      reason="%s"\n' "${_group_msg[$key]}"
            if printf '%s' "${_group_msg[$key]:-}" | grep -qiE 'bind: address already in use'; then
                local port
                port=$(printf '%s\n' "${_group_msg[$key]}" | grep -oE 'listen (tcp|tcp6) [^ ]*:([0-9]+)' | grep -oE '[0-9]+$' | head -1)
                printf '      %s💡%s host-port conflict на всех узлах — НЕ проблема одного пода.\n' "$CYN" "$NC"
                printf '         Проверить на каждом узле:\n'
                printf '           ss -lntp '"'"'( sport = :%s )'"'"'\n' "${port:-PORT}"
                printf '           systemctl status node_exporter   # частый виновник (systemd vs DS hostNetwork)\n'
            fi
        else
            while IFS=$'\t' read -r pod ctr; do
                [[ -z "$pod" ]] && continue
                _print_pod_ctr "✖" "$pod" "$ctr"
            done <<< "${_group_pods[$key]}"
        fi
    done
    summary_add 0 "CrashLoopBackOff: $count container(s)"
}

# Назначение:
#   Выводит OOMKilled / SIGKILL(exit=137) контейнеры с requests/limits
#   и подсказками для TSDB-workload'ов (Prometheus/Loki/Victoria, PVC-backed).
# Вход:
#   $1 — JSON-вывод `kubectl get pods -o json`.
_pods_oom() {
    local pods_json="$1"
    local oom
    oom=$(echo "$pods_json" | jq -r --argjson min "$CONCERNING_RESTARTS_MIN" "
        ${_JQ_DEF_SPEC_FOR_CONTAINER}
        .items[] | .metadata.name as \$p |
        ${_JQ_SPEC_CTRS} as \$spec_ctrs |
        ${_JQ_CS}[] |
        select(
            (.lastState.terminated.reason == \"OOMKilled\")
            or (.lastState.terminated.exitCode == 137 and .restartCount >= \$min)
        ) |
        . as \$cs |
        (spec_for_container(\$spec_ctrs; \$cs.name)) as \$spec |
        \"\(\$p)\t\(\$cs.name)\t\(\$spec.resources.requests.cpu // \"-\")\t\(\$spec.resources.limits.cpu // \"-\")\t\(\$spec.resources.requests.memory // \"-\")\t\(\$spec.resources.limits.memory // \"-\")\t\(\$cs.lastState.terminated.reason // \"?\")\"
    ")

    [[ -z "$oom" ]] && return

    _print_sub_section "OOMKilled / SIGKILL exit=137 (requests / limits):"

    # 1) Build oom_fmt — форматируем единицы
    local oom_fmt=""
    while IFS=$'\t' read -r pod ctr req_cpu lim_cpu req_mem lim_mem term_reason; do
        [[ -z "$pod" ]] && continue
        [[ "$req_cpu" != "-" ]] && { [[ "$req_cpu" =~ ^[0-9]+$ ]] && req_cpu="${req_cpu}" || req_cpu="$(cpu_to_milli "$req_cpu")m"; }
        [[ "$lim_cpu" != "-" ]] && { [[ "$lim_cpu" =~ ^[0-9]+$ ]] && lim_cpu="${lim_cpu}" || lim_cpu="$(cpu_to_milli "$lim_cpu")m"; }
        [[ "$req_mem" != "-" ]] && req_mem="$(mem_to_mi "$req_mem")Mi"
        [[ "$lim_mem" != "-" ]] && lim_mem="$(mem_to_mi "$lim_mem")Mi"
        oom_fmt+="${pod}"$'\t'"${ctr}"$'\t'"${req_cpu}"$'\t'"${lim_cpu}"$'\t'"${req_mem}"$'\t'"${lim_mem}"$'\t'"${term_reason:-?}"$'\n'
    done <<< "$oom"

    # 2) Compute widths
    local max_req max_lim
    max_req=$(echo "$oom_fmt" | awk -F'\t' '{w=length($3); if (w>m) m=w; w=length($5); if (w>m) m=w;} END{print m+0}')
    max_lim=$(echo "$oom_fmt" | awk -F'\t' '{w=length($4); if (w>m) m=w; w=length($6); if (w>m) m=w;} END{print m+0}')

    # 3) pod -> hasPVC map
    declare -A _POD_HAS_PVC=()
    while IFS=$'\t' read -r _pn _hp; do
        [[ -n "$_pn" ]] && _POD_HAS_PVC["$_pn"]="$_hp"
    done < <(printf '%s\n' "$pods_json" | jq -r '
        .items[] | .metadata.name as $p |
        (any(.spec.volumes[]?; .persistentVolumeClaim != null)) as $hp |
        "\($p)\t\(if $hp then "1" else "0" end)"
    ')

    # 4) Print + TSDB hints
    local oom_real=0 oom_other=0
    while IFS=$'\t' read -r pod ctr req_cpu lim_cpu req_mem lim_mem term_reason; do
        [[ -z "$pod" ]] && continue
        printf '    %s✖ %s/%s  [reason=%s]%s\n' \
            "$RED" "$(_shorten_pod_name "$pod")" "$(_shorten_pod_name "$ctr")" "${term_reason:-?}" "$NC"
        printf '        cpu:  req=%-*s    lim=%-*s\n' "$max_req" "$req_cpu" "$max_lim" "$lim_cpu"
        printf '        mem:  req=%-*s    lim=%-*s\n' "$max_req" "$req_mem" "$max_lim" "$lim_mem"

        # TSDB hint (Prometheus/Loki/Thanos/Victoria + PVC-backed)
        local _is_tsdb=0 _has_pvc="${_POD_HAS_PVC[$pod]:-0}"
        if [[ "$ctr" =~ ^(prometheus|thanos|victoria|vmselect|vmstorage|vminsert|loki)$ ]] || \
           [[ "$pod" =~ (prometheus|thanos|victoria|loki) ]]; then
            _is_tsdb=1
        fi
        if (( _is_tsdb == 1 )) && [[ "$term_reason" == "OOMKilled" ]] && [[ "$_has_pvc" == "1" ]]; then
            printf '        %s💡%s TSDB workload (PVC-backed): OOM обычно вызван одним из:\n' "$CYN" "$NC"
            printf '           • высокая cardinality (prometheus_tsdb_head_series)\n'
            printf '           • раздутые WAL/TSDB-блоки → replay OK, но compaction не влезает в лимит\n'
            printf '           • retention превышает размер PVC (retentionSize unset)\n'
            printf '           • kubectl logs %s -c %s --previous | grep -E "WAL replay|compaction|head series"\n' "$pod" "$ctr"
            printf '           • если в логах "WAL replay completed" перед kill → OOM на compaction (TSDB-петля)\n'
        fi

        if [[ "$term_reason" == "OOMKilled" ]]; then oom_real=$((oom_real+1)); else oom_other=$((oom_other+1)); fi
    done <<< "$oom_fmt"

    (( oom_real  > 0 )) && summary_add 0 "OOMKilled: $oom_real container(s)"
    (( oom_other > 0 )) && summary_add 1 "SIGKILL exit=137 (non-OOM): $oom_other container(s)"
}

# Назначение:
#   Выводит ошибки образов/контейнеров (ErrImagePull, ImagePullBackOff и т.п.)
#   с причиной из Warning-событий и подсказками (tag not found и др.).
# Вход:
#   $1 — JSON-вывод `kubectl get pods -o json`;
#   $2 — JSON-вывод `kubectl get events -o json`.
_pods_image_errors() {
    local pods_json="$1" events_json="$2"
    local img_err_raw
    img_err_raw=$(echo "$pods_json" | jq -r "
        ${_JQ_DEF_SPEC_FOR_CONTAINER}
        .items[] | .metadata.name as \$p |
        ${_JQ_SPEC_CTRS} as \$spec_ctrs |
        ${_JQ_CS}[] |
        select((.state.waiting.reason // \"\") | test(\"^(ErrImagePull|ImagePullBackOff|InvalidImageName|ErrImageNeverPull|CreateContainerConfigError|CreateContainerError|RunContainerError)\$\")) |
        . as \$cs |
        (spec_for_container(\$spec_ctrs; \$cs.name)) as \$spec |
        \"\(\$cs.state.waiting.reason)\t\(\$p)\t\(\$cs.name)\t\(\$spec.image // \"-\")\"
    ")

    if [[ -n "$img_err_raw" ]]; then
        _print_sub_section "Image / Container errors:"
        local cur_reason=""
        while IFS=$'\t' read -r reason pod ctr image; do
            [[ -z "$reason" ]] && continue
            if [[ "$reason" != "$cur_reason" ]]; then echo "    - $reason:"; cur_reason="$reason"; fi
            _print_pod_ctr "✖" "$pod" "$ctr"
            printf '        image=%s\n' "$image"

            local ev_msg short_reason
            ev_msg=$(printf '%s\n' "$events_json" | jq -r --arg pod "$pod" '
                .items[] |
                select(.involvedObject.name == $pod and .involvedObject.kind == "Pod" and .type == "Warning") |
                select(.message | test("Failed to pull image|configmap|secret"; "i")) | .message
            ' 2>/dev/null | head -n 1 || true)
            if [[ -n "$ev_msg" ]]; then
                short_reason=$(printf '%s\n' "$ev_msg" | grep -oiE '(manifest unknown|not found|unauthorized|timed out|i/o timeout|no such host|no space left|configmap "[^"]+" not found|secret "[^"]+" not found)' | head -n 1 || true)
                [[ -z "$short_reason" ]] && short_reason="$(printf '%s' "$ev_msg" | cut -c1-180)"
                printf '        reason: %s\n' "$short_reason"
                [[ "$short_reason" == *"not found"* ]] && printf '        %sℹ%s Hint: Image tag not found in Harbor. CI/CD pipeline might still be running.\n' "$CYN" "$NC"
            fi
        done <<< "$img_err_raw"
        summary_add 0 "image/container errors: $(echo "$img_err_raw" | wc -l)"
    fi
}

# Назначение:
#   Выводит Evicted-поды, сгруппированные по нормализованной причине.
# Вход:
#   $1 — JSON-вывод `kubectl get pods -o json`.
_pods_evicted() {
    local pods_json="$1"
    local evicted
    evicted=$(echo "$pods_json" | jq -r '
        .items[] |
        select(.status.phase == "Failed" and (.status.reason // "") == "Evicted") |
        (.status.message // "" | gsub("[\\n\\r\\t]+"; " ") | if . == "" then "unknown reason" else . end) as $msg |
        "\(.metadata.name)\t\($msg)"
    ')
    if [[ -n "$evicted" ]]; then
        local evicted_short=""
        while IFS=$'\t' read -r _p _msg; do
            [[ -z "$_p" ]] && continue
            evicted_short+="$(_shorten_pod_name "$_p")"$'\t'"$_msg"$'\n'
        done <<< "$evicted"
        evicted="${evicted_short%$'\n'}"

        _print_sub_section "Evicted (grouped by reason):"
        local threshold="${EVICTED_GROUP_THRESHOLD:-3}"
        local grouped
        grouped=$(printf '%s\n' "$evicted" | awk -F'\t' '
            $0 == "" { next } $1 == "" { next }
            {
                pod = $1; msg = $2; sub(/^The node was /, "", msg); idx = index(msg, ". ")
                if (idx > 0) msg = substr(msg, 1, idx - 1)
                sub(/\.$/, "", msg); if (length(msg) > 100) msg = substr(msg, 1, 100) "..."
                if (msg == "" || msg == "-") msg = "unknown reason"
                print msg "\t" pod
            }
        ')
        echo "$grouped" | awk -F'\t' '{ count[$1]++; pods[$1] = pods[$1] "\n✖ " $2 } END { for (r in count) printf "%d\t%s\n", count[r], r }' \
        | sort -rn | while IFS=$'\t' read -r cnt reason; do
            if (( cnt >= threshold )); then
                printf '    %sℹ%s %d pods evicted: "%s"\n' "$CYN" "$NC" "$cnt" "$reason"
            else
                printf '    %s⚠ %d pod(s) evicted: "%s"%s\n' "$YEL" "$cnt" "$reason" "$NC"
                echo "$grouped" | awk -F'\t' -v r="$reason" '$1==r {print "        ✖ " $2}' | sed "s/        ✖ \(.*\)/        ${RED}✖ \1${NC}/"
            fi
        done
        summary_add 1 "evicted pods: $(echo "$evicted" | wc -l)"
    fi
}

# Назначение:
#   Собирает сводку по подам: фазы, restarts, CrashLoopBackOff, OOMKilled,
#   Evicted, Image/Container errors.
check_pods() {
    _start_timer
    log_section "PODS"
    local pods_json events_json
    pods_json=$(_k8s_get pods)
    events_json=$(_k8s_get events)
    [[ "$pods_json" == "{}" ]] && { err "cannot list pods"; return; }

    _pods_summary         "$pods_json"
    _pods_bad_states      "$pods_json"
    _pods_restarts        "$pods_json"
    _pods_crashloop       "$pods_json"
    _pods_oom             "$pods_json"
    _pods_image_errors    "$pods_json" "$events_json"
    _pods_evicted         "$pods_json"
    _end_timer
}

# Назначение:
#   Проверяет PodDisruptionBudget: находит те, что блокируют drain
#   (disruptionsAllowed == 0), и те, где currentHealthy < desiredHealthy.
check_pdb() {
    log_section "POD DISRUPTION BUDGETS"

    local json
    json=$(_k8s_get pdb)

    local total
    total=$(echo "$json" | jq '.items | length // 0')
    (( total == 0 )) && { echo "  (no PDB)"; return; }

    echo "$json" | jq -r '
        .items[] |
        .metadata.name as $n |
        ((.spec.minAvailable // .spec.maxUnavailable) // "?") as $constraint |
        (.status.currentHealthy // 0) as $healthy |
        (.status.desiredHealthy // 0) as $desired |
        (.status.disruptionsAllowed // 0) as $allowed |
        "\($n)\t\($constraint)\t\($healthy)\t\($desired)\t\($allowed)"
    ' | while IFS=$'\t' read -r name constraint healthy desired allowed; do
        local status="✔" status_color="$GRN"
        if (( allowed == 0 )); then status="⚠"; status_color="$YEL"; fi
        if (( healthy < desired )); then status="✖"; status_color="$RED"; fi
        local healthy_str
        if (( desired == 0 )); then
            healthy_str="healthy=${healthy}"
        else
            healthy_str="healthy=${healthy}/${desired}"
        fi
        printf '  %s%s %-30s constraint=%-15s %s allowed=%s%s\n' \
            "$status_color" "$status" "$name" "$constraint" "$healthy_str" "$allowed" "$NC"
    done

    local blocked below_desired
    blocked=$(echo "$json" | jq '[.items[] | select((.status.disruptionsAllowed // 0) == 0)] | length')
    below_desired=$(echo "$json" | jq '[.items[] | select((.status.currentHealthy // 0) < (.status.desiredHealthy // 0))] | length')

    (( blocked > 0 )) && summary_add 1 "$blocked PDB(s) block disruptions (drain will hang)"
    (( below_desired > 0 )) && summary_add 0 "$below_desired PDB(s) below desired healthy count"
}

# Назначение:
#   Показывает ResourceQuota (hard vs used) и наличие LimitRange в namespace.
#   Подсвечивает квоты, утилизированные >= 85% (жёлтый) и >= 95% (красный).
# Примечание:
#   Процент считается только если hard и used — чистые числа (без единиц).
#   Для CPU/memory в разных единицах (cores/Mi/Gi) показывается как есть.
check_quota() {
    log_section "RESOURCE QUOTA / LIMIT RANGE"

    # --- ResourceQuota ---
    local quota_json
    quota_json=$(_k8s_get resourcequota)

    local quota_total
    quota_total=$(echo "$quota_json" | jq '.items | length // 0')

    if (( quota_total == 0 )); then
        echo "  ResourceQuota: (none)"
    else
        echo "  ResourceQuota:"
        local quota_issues=0

        while IFS=$'\t' read -r name resource hard used; do
            [[ -z "$name" ]] && continue
            local pct="-" color=""
            if [[ "$hard" =~ ^[0-9]+$ && "$used" =~ ^[0-9]+$ && "$hard" -gt 0 ]]; then
                pct=$(( used * 100 / hard ))
                (( pct >= 95 )) && color="$RED"
                (( pct >= 85 && pct < 95 )) && color="$YEL"
                (( pct >= 85 )) && quota_issues=$(( quota_issues + 1 ))
            fi
            printf '  %s%-25s %-22s %s/%s (%s)%s\n' \
                "$color" "$name" "$resource" "$used" "$hard" "$pct" "$NC"
        done < <(echo "$quota_json" | jq -r '
            .items[] |
            .metadata.name as $n |
            (.status.hard // {}) as $hard |
            (.status.used // {}) as $used |
            ($hard | to_entries[] | select(.key | test("^(requests\\.cpu|requests\\.memory|limits\\.cpu|limits\\.memory|pods)$"))) |
            "\($n)\t\(.key)\t\(.value)\t($used[.key] // "0")"
        ')
        (( quota_issues > 0 )) && summary_add 1 "$quota_issues quota metric(s) above 85% utilization"
    fi

    # --- LimitRange ---
    local lr_json
    lr_json=$(_k8s_get limitrange)

    local lr_total
    lr_total=$(echo "$lr_json" | jq '.items | length // 0')

    if (( lr_total == 0 )); then
        echo "  LimitRange:    (none)"
    else
        echo "  LimitRange:"
        echo "$lr_json" | jq -r '
            .items[] | .metadata.name as $n |
            (.spec.limits // [])[] |
            "\($n)\t\(.type // "?")\t" +
            ((.default["cpu"] // "-") + "/" + (.default["memory"] // "-")) + "\t" +
            ((.defaultRequest["cpu"] // "-") + "/" + (.defaultRequest["memory"] // "-"))
        ' | sort -u | while IFS=$'\t' read -r name type defaults requests; do
            printf '    %-25s type=%-12s default=%-20s request=%s\n' \
                "$name" "$type" "$defaults" "$requests"
        done
    fi
}

# Назначение:
#   Проверяет privileged=true в контейнерах; печатает найденные пары pod/ctr.
# Вход:
#   $1 — JSON-вывод `kubectl get pods -o json`.
# Возврат:
#   0 — нарушений нет;
#   1 — найдены нарушения.
_check_security_privileged() {
    local pods_json="$1"
    local privileged
    privileged=$(echo "$pods_json" | jq -r "
        .items[] | .metadata.name as \$p |
        ${_JQ_SPEC_CTRS}[] |
        select(.securityContext.privileged == true) |
        \"\(\$p)\t\(.name)\"
    ")

    if [[ -n "$privileged" ]]; then
        while IFS=$'\t' read -r pod ctr; do
            echo "  ${RED}✖ $(_shorten_pod_name "$pod")/$(_shorten_pod_name "$ctr") — privileged=true${NC}"
        done <<< "$privileged"
        return 1
    fi
    return 0
}

# Назначение:
#   Проверяет hostNetwork / hostPID / hostIPC (системные поды исключаются по имени).
# Вход:
#   $1 — JSON-вывод `kubectl get pods -o json`.
# Возврат:
#   0 — нарушений нет;
#   1 — найдены нарушения.
_check_security_host_modes() {
    local pods_json="$1"
    local host_modes
    host_modes=$(echo "$pods_json" | jq -r '
        .items[] | .metadata.name as $p |
        select($p | test("node-exporter|kube-proxy|cni-|kube-flannel|calico-node|weave|cilium|multus|kube-router") | not) |
        (if .spec.hostNetwork == true then "hostNetwork" else empty end),
        (if .spec.hostPID     == true then "hostPID"     else empty end),
        (if .spec.hostIPC     == true then "hostIPC"     else empty end) |
        "\($p)\t\(.)"
    ' | sort -u)

    if [[ -n "$host_modes" ]]; then
        while IFS=$'\t' read -r pod mode; do
            echo "  ${RED}✖ $(_shorten_pod_name "$pod") — $mode${NC}"
        done <<< "$host_modes"
        return 1
    fi
    return 0
}

# Назначение:
#   Проверяет запуск от root (runAsNonRoot != true и runAsUser 0/null).
# Вход:
#   $1 — JSON-вывод `kubectl get pods -o json`.
# Возврат:
#   0 — нарушений нет;
#   1 — найдены нарушения.
_check_security_run_as_root() {
    local pods_json="$1"
    local root_containers
    root_containers=$(echo "$pods_json" | jq -r "
        .items[] | .metadata.name as \$p |
        ${_JQ_SPEC_CTRS}[] |
        select(.securityContext.runAsNonRoot != true) |
        select(.securityContext.runAsUser == null or .securityContext.runAsUser == 0) |
        \"\(\$p)\t\(.name)\"
    ")

    if [[ -n "$root_containers" ]]; then
        local root_count
        root_count=$(printf '%s\n' "$root_containers" | grep -c . || true)
        if (( SECURITY_FULL )); then
            while IFS=$'\t' read -r pod ctr; do
                echo "  ${YEL}⚠ $(_shorten_pod_name "$pod")/$(_shorten_pod_name "$ctr") — may run as root${NC}"
            done <<< "$root_containers"
        else
            echo "  ${YEL}⚠ $root_count container(s) may run as root (raise SECURITY_FULL=1 to list)${NC}"
        fi
        return 1
    fi
    return 0
}

# Назначение:
#   Проверяет Security Context подов namespace:
#     - privileged=true в любом контейнере;
#     - hostNetwork / hostPID / hostIPC;
#     - запуск от root (runAsNonRoot != true и runAsUser == 0 или не задан).
check_security() {
    log_section "SECURITY CONTEXT"

    local pods_json
    pods_json=$(echo "$(_k8s_get pods)" | jq '{items: [.items[] | select(.status.phase != "Succeeded")]}')

    local issues=0
    _check_security_privileged "$pods_json" || issues=$(( issues + 1 ))
    _check_security_host_modes "$pods_json" || issues=$(( issues + 1 ))
    _check_security_run_as_root "$pods_json" || issues=$(( issues + 1 ))

    if (( issues == 0 )); then
        ok "no security issues detected"
    else
        summary_add 1 "security issues detected in $issues category(ies)"
    fi
}

# Назначение:
#   Показывает состояние Job'ов namespace.
check_jobs() {
    log_section "JOBS"

    local json
    json=$(_k8s_get jobs)
    [[ "$json" == "{}" ]] && return

    local total
    total=$(echo "$json" | jq '.items | length')
    (( total == 0 )) && { echo "  (no jobs)"; return; }

    local ok_count fail_count active_count
    # Успешные: completions достигнуты
    ok_count=$(echo "$json" | jq '[.items[] | select((.status.succeeded // 0) >= (.spec.completions // 1))] | length')

    # Проваленные: не достигли completions, но есть failed > 0
    fail_count=$(echo "$json" | jq '[.items[] | select((.status.succeeded // 0) < (.spec.completions // 1)) | select((.status.failed // 0) > 0)] | length')

    # Активные: не достигли completions, failed == 0, active > 0
    active_count=$(echo "$json" | jq '[.items[] | select((.status.succeeded // 0) < (.spec.completions // 1)) | select((.status.failed // 0) == 0) | select((.status.active // 0) > 0)] | length')

    kv "Total" "$total"
    kv "Succeeded" "$ok_count"
    kv "Failed" "$fail_count"
    if (( active_count > 0 )); then kv "Active" "$active_count"; fi

    if (( JOBS_FULL )); then
        echo
        echo "  All jobs:"
        echo "$json" | jq -r '
            .items[] |
            .metadata.name as $n |
            (.status.succeeded // 0) as $s |
            (.status.failed    // 0) as $f |
            (.spec.completions // 1) as $c |
            "  \(if $s == $c then "✔" else "⚠" end) \($n)  completions=\($s)/\($c) failed=\($f)"
        ' | sed -E "s/^  ✔(.*)/  ${GRN}✔\1${NC}/g; s/^  ⚠(.*)/  ${YEL}⚠\1${NC}/g"
    fi

    if (( fail_count > 0 )); then
        echo
        echo "  ${YEL}⚠ Jobs with completions not reached:${NC}"
        echo "$json" | jq -r '
            .items[] |
            select((.status.succeeded // 0) < (.spec.completions // 1)) |
            select((.status.failed // 0) > 0) |
            (.status.conditions // []) as $conds |
            ([$conds[]? | select(.status == "True") | .type] | join(",")) as $cond_types |
            "    \(.metadata.name)  completions=\(.status.succeeded // 0)/\(.spec.completions // 1) failed=\(.status.failed // 0)  conditions=\(if $cond_types == "" then "-" else $cond_types end)"
        '
        local deadline_jobs
        deadline_jobs=$(echo "$json" | jq -r '
            .items[] | 
            select(.status.conditions[]?.reason == "DeadlineExceeded") | 
            .metadata.name
        ')
        if [[ -n "$deadline_jobs" ]]; then
            while IFS= read -r jname; do
                [[ -z "$jname" ]] && continue
                echo "    ${CYN}ℹ${NC} Hint: Job $jname hit DeadlineExceeded. Check if dependencies (DB/NATS) were available during execution."
            done <<< "$deadline_jobs"
        fi
        summary_add 1 "$fail_count job(s) failed"
    fi
}

# Назначение:
#   Проверяет cert-manager Certificate: статус Ready и срок действия.
#   Подсвечивает сертификаты, истекающие менее чем через 30 дней.
# Примечание:
#   Если CRD certificates.cert-manager.io отсутствует — секция пропускается.
check_certs() {
    log_section "CERTIFICATES (cert-manager)"

    if ! kubectl get crd certificates.cert-manager.io >/dev/null 2>&1; then
        echo "  (cert-manager CRD not found, skipping)"
        return
    fi

    local json
    json=$(_k8s_get certificates)
    [[ "$json" == "{}" ]] && return

    local total
    total=$(echo "$json" | jq '.items | length // 0')
    (( total == 0 )) && { echo "  (no Certificates)"; return; }

    local not_ready=0 expiring=0
    while IFS=$'\t' read -r name ready expiration; do
        [[ -z "$name" ]] && continue
        local status="✔" status_color="$GRN"
        if [[ "$ready" != "True" ]]; then
            status="✖"; status_color="$RED"
            not_ready=$(( not_ready + 1 ))
        elif [[ -n "$expiration" && "$expiration" != "null" ]]; then
            local exp_epoch now_epoch days_left
            exp_epoch=$(date -d "$expiration" +%s 2>/dev/null || echo 0)
            now_epoch=$(date +%s)
            days_left=$(( (exp_epoch - now_epoch) / 86400 ))
            if (( days_left < 7 )); then
                status="✖"; status_color="$RED"; expiring=$(( expiring + 1 ))
            elif (( days_left < 30 )); then
                status="⚠"; status_color="$YEL"; expiring=$(( expiring + 1 ))
            fi
        fi
        printf '  %s%s %-40s ready=%-7s expires=%s%s\n' \
            "$status_color" "$status" "$name" "$ready" "${expiration:-unknown}" "$NC"
    done < <(echo "$json" | jq -r '
        .items[] |
        .metadata.name as $n |
        ((.status.conditions // []) | map(select(.type == "Ready")) | .[0].status // "Unknown") as $r |
        (.status.expirationTime // .status.notAfter // "") as $exp |
        "\($n)\t\($r)\t\($exp)"
    ')

    (( not_ready > 0 )) && summary_add 0 "$not_ready certificate(s) not Ready"
    (( expiring > 0 )) && summary_add 1 "$expiring certificate(s) expiring soon (<30d)"
}

# Назначение:
#   Строит таблицу по контейнерам: requests/limits CPU/памяти, фактическое потребление.
#   Подсвечивает контейнеры без resources и близкие к limit.
check_resources() {
    _start_timer
    log_section "RESOURCES (requests / limits / usage)"

    local spec_table usage_table
    local high_consumers=""
    local line pods_json
    pods_json=$(_k8s_get pods)

    spec_table=$(printf '%s\n' "$pods_json" | jq -r --argjson full "$RESOURCES_FULL" '
        .items[]
        | if $full == 1 then . else select(.status.phase != "Succeeded") end
        | .metadata.name as $p | .spec.containers[] |
        [
            $p, .name,
            (.resources.requests.cpu // "-"), (.resources.requests.memory // "-"),
            (.resources.limits.cpu   // "-"), (.resources.limits.memory   // "-")
        ] | @tsv
    ')
    if [[ -z "$spec_table" ]]; then
        warn "no pod specs in namespace $NS"
        return
    fi
    
    local max_name=15
    while IFS=$'\t' read -r _pod _ctr _; do
        [[ -z "$_pod" ]] && continue
        local _n
        _n="$(_shorten_pod_name "$_pod")/$_ctr"
        (( ${#_n} > max_name )) && max_name=${#_n}
    done <<< "$spec_table"
    (( max_name > 70 )) && max_name=70

    if kubectl top pods -n "$NS" --no-headers >/dev/null 2>&1; then
        local _top_key="metrics:pods:${NS}"
        if [[ -z "${_K8S_CACHE[$_top_key]:-}" ]]; then
            _K8S_CACHE["$_top_key"]="$(kubectl top pods -n "$NS" --containers --no-headers 2>/dev/null || true)"
        fi
        usage_table="${_K8S_CACHE[$_top_key]}"
    else
        warn "metrics-server unavailable — usage columns will be '-'"
        usage_table=""
    fi

    printf '  %-*s %-9s %-9s %-8s %-5s %-9s %-9s %-8s %-5s\n' \
        "$max_name" "POD/CONTAINER" "req_cpu" "lim_cpu" "use_cpu" "CPU%" \
        "req_mem" "lim_mem" "use_mem" "MEM%"

    local req_gt_lim_list=""
    local near_limit_count=0
    local near_limit_examples=""

    while IFS=$'\t' read -r pod ctr req_cpu req_mem lim_cpu lim_mem; do
        local use_cpu="-" use_mem="-"
        if [[ -n "$usage_table" ]]; then
            line=$(printf '%s\n' "$usage_table" | awk -v p="$pod" -v c="$ctr" '$1==p && $2==c {print $3" "$4; exit}')
            if [[ -n "$line" ]]; then
                use_cpu=$(echo "$line" | awk '{print $1}')
                use_mem=$(echo "$line" | awk '{print $2}')
            fi
        fi

        if [[ "$req_cpu" == "-" && "$lim_cpu" == "-" && "$req_mem" == "-" && "$lim_mem" == "-" \
              && "$use_cpu" == "-" && "$use_mem" == "-" ]]; then
            continue
        fi

        # Скрыть строки с нулевым потреблением и полными лимитами (если не --resources-full)
        if (( ! RESOURCES_FULL )); then
            local _uc_m="" _um_m=""
            [[ "$use_cpu" != "-" ]] && _uc_m=$(cpu_to_milli "$use_cpu")
            [[ "$use_mem" != "-" ]] && _um_m=$(mem_to_mi "$use_mem")
            if [[ -z "$_uc_m" || "$_uc_m" == "0" ]] && [[ -z "$_um_m" || "$_um_m" == "0" ]] \
               && [[ "$req_cpu" != "-" && "$lim_cpu" != "-" && "$req_mem" != "-" && "$lim_mem" != "-" ]]; then
                continue
            fi
        fi

        local cpu_pct="-" mem_pct="-"
        if [[ "$lim_cpu" != "-" && "$use_cpu" != "-" ]]; then
            local lc uc; lc=$(cpu_to_milli "$lim_cpu"); uc=$(cpu_to_milli "$use_cpu")
            [[ -n "$lc" && "$lc" -gt 0 ]] && cpu_pct=$(( uc * 100 / lc ))
        fi
        if [[ "$lim_mem" != "-" && "$use_mem" != "-" ]]; then
            local lm um; lm=$(mem_to_mi "$lim_mem"); um=$(mem_to_mi "$use_mem")
            [[ -n "$lm" && "$lm" -gt 0 ]] && mem_pct=$(( um * 100 / lm ))
        fi

        local uc_milli="" um_mi=""
        [[ "$use_cpu" != "-" ]] && uc_milli=$(cpu_to_milli "$use_cpu")
        [[ "$use_mem" != "-" ]] && um_mi=$(mem_to_mi "$use_mem")

        local hl=""
        if [[ "$lim_cpu" == "-" && -n "$uc_milli" && "$uc_milli" -ge "$HIGH_CONSUMER_CPU_MILLI" ]]; then
            hl="${hl} no_lim_cpu"
        fi
        if [[ "$lim_mem" == "-" && -n "$um_mi" && "$um_mi" -ge "$HIGH_CONSUMER_MEM_MI" ]]; then
            hl="${hl} no_lim_mem"
        fi
        if [[ -n "$hl" ]]; then
            printf -v line '  %s⚠ %-60s use_cpu=%-6s use_mem=%-8s (%s)%s\n' \
                "$YEL" "$(_shorten_pod_name "$pod")/$(_shorten_pod_name "$ctr")" "$use_cpu" "$use_mem" "${hl# }" "$NC"
            high_consumers+="$line"
        fi

        local short_pod short_ctr
        short_pod=$(_shorten_pod_name "$pod")
        short_ctr=$(_shorten_pod_name "$ctr")

        local name="${short_pod}/${short_ctr}"
        if (( ${#name} > max_name )); then
            local avail=$(( max_name - ${#short_pod} - 1 ))
            if (( avail < 10 )); then
                # pod настолько длинный, что даже после сокращения не влезает —
                # обрезаем pod, оставляя под ctr хотя бы 10 символов.
                short_pod=$(_truncate_name "$short_pod" $(( max_name - 11 )))
                avail=10
            fi
            short_ctr=$(_truncate_name "$short_ctr" "$avail")
            name="${short_pod}/${short_ctr}"
        fi

        local req_mem_fmt="$req_mem" lim_mem_fmt="$lim_mem"
        [[ "$req_mem" != "-" ]] && req_mem_fmt="$(mem_to_mi "$req_mem")Mi"
        [[ "$lim_mem" != "-" ]] && lim_mem_fmt="$(mem_to_mi "$lim_mem")Mi"

        # --- Валидация requests <= limits (ловит опечатки в манифесте) ---
        if [[ "$req_cpu" != "-" && "$lim_cpu" != "-" ]]; then
            local _rc_m _lc_m
            _rc_m=$(cpu_to_milli "$req_cpu"); _lc_m=$(cpu_to_milli "$lim_cpu")
            if [[ -n "$_rc_m" && -n "$_lc_m" && "$_rc_m" -gt "$_lc_m" ]]; then
                req_gt_lim_list+="  ${YEL}⚠ $(_shorten_pod_name "$pod")/$(_shorten_pod_name "$ctr")  req_cpu=$req_cpu > lim_cpu=$lim_cpu${NC}"$'\n'
            fi
        fi
        if [[ "$req_mem" != "-" && "$lim_mem" != "-" ]]; then
            local _rm_m _lm_m
            _rm_m=$(mem_to_mi "$req_mem"); _lm_m=$(mem_to_mi "$lim_mem")
            if [[ -n "$_rm_m" && -n "$_lm_m" && "$_rm_m" -gt "$_lm_m" ]]; then
                req_gt_lim_list+="  ${YEL}⚠ $(_shorten_pod_name "$pod")/$(_shorten_pod_name "$ctr")  req_mem=$req_mem > lim_mem=$lim_mem${NC}"$'\n'
            fi
        fi

        # --- near-limit: >= RESOURCE_CRIT_PCT% of limit ---
        if [[ "$cpu_pct" != "-" && "$cpu_pct" -ge $RESOURCE_CRIT_PCT ]] || \
           [[ "$mem_pct" != "-" && "$mem_pct" -ge $RESOURCE_CRIT_PCT ]]; then
            near_limit_count=$(( near_limit_count + 1 ))
            if (( near_limit_count <= 3 )); then
                local _cpu_disp="-" _mem_disp="-"
                [[ "$cpu_pct" != "-" ]] && _cpu_disp="${cpu_pct}%cpu"
                [[ "$mem_pct" != "-" ]] && _mem_disp="${mem_pct}%mem"
                near_limit_examples+=" $(_shorten_pod_name "$pod")/$(_shorten_pod_name "$ctr")(${_cpu_disp}/${_mem_disp});"
            fi
        fi

        local color=""
        [[ "$cpu_pct" != "-" && "$cpu_pct" -ge $RESOURCE_WARN_PCT ]] && color="$YEL"
        [[ "$mem_pct" != "-" && "$mem_pct" -ge $RESOURCE_WARN_PCT ]] && color="$YEL"
        [[ "$cpu_pct" != "-" && "$cpu_pct" -ge $RESOURCE_CRIT_PCT ]] && color="$RED"
        [[ "$mem_pct" != "-" && "$mem_pct" -ge $RESOURCE_CRIT_PCT ]] && color="$RED"

        printf '  %s%-*s %-9s %-9s %-8s %-5s %-9s %-9s %-8s %-5s%s\n' \
            "$color" "$max_name" "$name" "$req_cpu" "$lim_cpu" "$use_cpu" "$cpu_pct" \
            "$req_mem_fmt" "$lim_mem_fmt" "$use_mem" "$mem_pct" "$NC"
    done <<< "$spec_table"
    
    if (( near_limit_count > 0 )); then
        summary_add 1 "$near_limit_count container(s) at >= ${RESOURCE_CRIT_PCT}% of limit — CPU/mem throttling may cause probe timeouts, exit=137:${near_limit_examples%;}"
    fi

    if [[ -n "$req_gt_lim_list" ]]; then
        echo
        echo "  Containers with requests > limits (invalid manifest):"
        printf '%s' "$req_gt_lim_list"
        summary_add 0 "requests > limits in $(printf '%s' "$req_gt_lim_list" | grep -c '⚠') container(s) — invalid manifest"
    fi

    local missing_raw
    local full_flag=0
    (( RESOURCES_FULL )) && full_flag=1
    missing_raw=$(printf '%s\n' "$pods_json" | jq -r \
        --arg skip "$RESOURCES_SKIP_PATTERN" \
        --argjson full "$full_flag" '
        .items[]
        | if $full == 1 then . else select(.status.phase != "Succeeded") end
        | .metadata.name as $p
        | .spec.containers[]
        | select(.name | test($skip) | not)
        | . as $c
        | ($c.resources.requests.cpu    // null) as $rc
        | ($c.resources.requests.memory // null) as $rm
        | ($c.resources.limits.cpu      // null) as $lc
        | ($c.resources.limits.memory   // null) as $lm
        | if ($rc == null and $rm == null and $lc == null and $lm == null) then
              "\($p)\t\($c.name)\tfull\t"
          elif ($rc == null or $rm == null) then
              ([($rc == null) | if . then "req_cpu" else empty end,
                ($rm == null) | if . then "req_mem" else empty end] | join(" ")) as $m
              | "\($p)\t\($c.name)\treq\tmissing: \($m)"
          elif ($lc == null or $lm == null) then
              ([($lc == null) | if . then "lim_cpu" else empty end,
                ($lm == null) | if . then "lim_mem" else empty end] | join(" ")) as $m
              | "\($p)\t\($c.name)\tlim\t(no limits): \($m)"
          else empty
          end
    ')

    if [[ -n "$missing_raw" ]]; then
        local req_out="" lim_out="" lim_count=0
        local full_out="" full_count=0

        while IFS=$'\t' read -r pod ctr kind detail; do
            [[ -z "$pod" ]] && continue
            local short
            short="$(_shorten_pod_name "$pod")/$(_shorten_pod_name "$ctr")"
            case "$kind" in
                full)
                    full_out+="  ${YEL}⚠ $short — полностью без resources${NC}"$'\n'
                    full_count=$(( full_count + 1 ))
                    ;;
                req)  req_out+="  ${YEL}⚠ $short $detail${NC}"$'\n' ;;
                lim)  lim_out+="  ${CYN}ℹ${NC} $short $detail"$'\n'; lim_count=$(( lim_count + 1 )) ;;
            esac
        done <<< "$missing_raw"

        # Полностью без resources: при --resources-full — список, иначе — первые 3 + сводка.
        if (( full_count > 0 )); then
            echo; echo "  Containers without any resources (scheduling may fail):"
            if (( RESOURCES_FULL )); then
                printf '%s' "$full_out"
            else
                local preview_n=3
                printf '%s' "$full_out" | head -n "$preview_n"
                if (( full_count > preview_n )); then
                    printf '  %s⚠ ... and %d more container(s) completely without resources (raise --resources-full to see the full list)%s\n' "$YEL" "$(( full_count - preview_n ))" "$NC"
                fi
            fi
        fi

        if [[ -n "$req_out" ]]; then
            echo; echo "  Containers without requests (scheduling may fail):"
            printf '%s' "$req_out"
        fi

        if (( lim_count > 0 )); then
            echo
            if (( RESOURCES_FULL )); then
                printf '  Containers without limits (%s%s%s; показаны все, т.к. --resources-full):\n' "$YEL" "$lim_count" "$NC"
                printf '%s' "$lim_out"
            else
                printf '  Containers without limits: %s%s%s (raise --resources-full to see the list)\n' "$YEL" "$lim_count" "$NC"
            fi
            summary_add 1 "$lim_count container(s) without limits"
        fi
    fi

    if [[ -n "$high_consumers" ]]; then
        echo
        echo "  High consumers without limits (CPU >= ${HIGH_CONSUMER_CPU_MILLI}m or MEM >= ${HIGH_CONSUMER_MEM_MI}Mi):"
        printf '%s' "$high_consumers"
        local hc_count
        hc_count=$(printf '%s' "$high_consumers" | grep -c '⚠' || true)

        # Ищем критический пережор CPU (> 1000m) без лимитов
        local critical_cpu_consumers
        critical_cpu_consumers=$(printf '%s\n' "$high_consumers" | grep -oE 'use_cpu=[0-9]+m' | awk -F'=' '{gsub(/m/,"",$2); if($2>=1000) print $0}' || true)

        if [[ -n "$critical_cpu_consumers" ]]; then
            summary_add 0 "CRITICAL: $hc_count container(s) without limits. Some use >1000m CPU (risk of node starvation)"
        else
            summary_add 1 "high consumers without limits: $hc_count"
        fi
    fi

    _end_timer
}

# Назначение:
#   Пробегает по всем подам и ищет в логах строки, матчащие ERROR_PATTERN.
#   Для подов с restartCount > 0 дополнительно снимает логи предыдущего запуска.
check_logs() {
    _start_timer
    local since_disp="${LOG_SINCE:-all}"
    [[ "$since_disp" == "0" ]] && since_disp="all"

    log_section "ERROR LOGS (since ${since_disp}, tail ${LOG_TAIL})"

    local pods pods_json
    pods_json=$(_k8s_get pods)
    pods=$(printf '%s\n' "$pods_json" | jq -r '.items[].metadata.name')
    [[ -z "$pods" ]] && { warn "no pods"; return; }
    
    _TMP_DIR=$(mktemp -d)
    local tmp_dir="$_TMP_DIR"

    local -a since_opt=()
    if [[ -n "$LOG_SINCE" && "$LOG_SINCE" != "0" ]]; then
        since_opt=(--since="$LOG_SINCE")
    fi

    # Один проход по pods_json — дальше работаем с лёгкими строками
    local pod_meta
    pod_meta=$(printf '%s\n' "$pods_json" | jq -r "
        .items[] |
        .metadata.name as \$p |
        ([${_JQ_SPEC_CTRS}[]?.name] | join(\",\")) as \$ctrs |
        ([${_JQ_CS}[]?.restartCount // 0] | max // 0) as \$maxrc |
        \"\(\$p)\t\(\$ctrs)\t\(\$maxrc)\"
    ")

    (( LOG_PARALLEL < 1 )) && LOG_PARALLEL=1
    while IFS=$'\t' read -r pod ctrs_csv rc; do
        [[ -z "$pod" ]] && continue
        while (( $(jobs -rp | wc -l) >= LOG_PARALLEL )); do wait -n; done
        (
            local -a ctrs=()
            IFS=',' read -ra ctrs <<< "$ctrs_csv"

            for ctr in "${ctrs[@]}"; do
                [[ -z "$ctr" ]] && continue
                [[ -z "$pod" ]] && continue
                local hits
                hits=$(timeout 10s kubectl logs -n "$NS" "$pod" -c "$ctr" \
                        "${since_opt[@]}" --tail="$LOG_TAIL" 2>/dev/null \
                    | sed -E 's/\x1b\[[0-9;]*[a-zA-Z]//g' \
                    | grep -aiE "$ERROR_PATTERN" | grep -aviE "$ERROR_EXCLUDE" || true)
                if [[ -n "$hits" ]]; then
                    local cleaned=""
                    while IFS= read -r line; do
                        _is_severe_log "$line" || continue
                        cleaned+="$(_clean_log_line "$line")"$'\n'
                    done <<< "$hits"
                    if [[ -n "$cleaned" ]]; then
                        local c403=0
                        c403=$(printf '%s\n' "$cleaned" | grep -c '403' || true)
                        if (( c403 > 10 )); then
                            # 403-спам: печатаем только агрегат, детали скрываем
                            {
                                echo "  [current] $(_shorten_pod_name "$pod")/$(_shorten_pod_name "$ctr")"
                                echo "    ${YEL}⚠ RBAC 403-spam: ${c403} events (SA lacks cluster-scope permissions; see RBAC section)${NC}"
                            } >> "$tmp_dir/$pod.log"
                        else
                            {
                                echo "  [current] $(_shorten_pod_name "$pod")/$(_shorten_pod_name "$ctr")"
                                _print_grouped_errors "$cleaned"
                            } >> "$tmp_dir/$pod.log"
                        fi

                        # Детектор TTL-бага ClickHouse
                        if printf '%s\n' "$cleaned" | grep -q 'failed at position 24'; then
                            touch "$tmp_dir/ttl_bug.flag"
                        fi

                        # Детектор спама 403
                        local count_403
                        count_403=$(printf '%s\n' "$cleaned" | grep -c '403' || true)
                        if (( count_403 > 10 )); then
                            echo "$(_shorten_pod_name "$pod")" >> "$tmp_dir/403_spam.list"
                        fi

                        # --- Специфичные подсказки для NATS ---
                        if [[ "$pod" == *"nats"* ]] || [[ "$ctr" == *"nats"* ]]; then
                            # Детектор Leafnode Stale Connection
                            if printf '%s\n' "$cleaned" | grep -qiE 'stale connection|slow consumer|write deadline|leafnode connection closed'; then
                                touch "$tmp_dir/nats_leafnode_bug.flag"
                            fi
                            if printf '%s\n' "$cleaned" | grep -qi "took too long"; then
                                echo "  ${CYN}ℹ${NC} Hint: 'took too long' detected. Check CPU throttling, Disk IO, or increase probe timeout." >> "$tmp_dir/$pod.log"
                            fi
                            if printf '%s\n' "$cleaned" | grep -qi "max_payload exceeded"; then
                                echo "  ${CYN}ℹ${NC} Hint: 'max_payload exceeded'. Message too large. Increase max_payload in NATS config." >> "$tmp_dir/$pod.log"
                            fi
                            if printf '%s\n' "$cleaned" | grep -qi "maximum bytes exceeded"; then
                                echo "  ${CYN}ℹ${NC} Hint: 'maximum bytes exceeded'. Stream limit reached. Check stream limits or purge." >> "$tmp_dir/$pod.log"
                            fi
                        fi
                        if printf '%s\n' "$cleaned" | grep -qi "bind: address already in use"; then
                            local bind_port
                            bind_port=$(printf '%s\n' "$cleaned" \
                                | grep -oE 'listen (tcp|tcp6) [^ ]*:([0-9]+)' \
                                | grep -oE '[0-9]+$' | head -1)
                            {
                                echo "  ${CYN}ℹ${NC} Hint: port ${bind_port:-?:?} is already in use on the node."
                                echo "  ${CYN}ℹ${NC}   Check on each node:"
                                echo "  ${CYN}ℹ${NC}     ss -lntp '( sport = :${bind_port:-PORT} )'"
                                echo "  ${CYN}ℹ${NC}     systemctl status node_exporter   # if this is node-exporter"
                                echo "  ${CYN}ℹ${NC}   Common cause: a systemd service on the host (node_exporter, kubelet) vs DS with hostNetwork=true."
                            } >> "$tmp_dir/$pod.log"
                        fi
                        if [[ "$ctr" == *"reloader"* ]]; then
                            if printf '%s\n' "$cleaned" | grep -qi "too many open files"; then
                                echo "  ${CYN}ℹ${NC} Hint: 'too many open files' in reloader. Check node sysctl fs.inotify.max_user_instances." >> "$tmp_dir/$pod.log"
                            fi
                        fi
                        if [[ "$pod" == *"vector"* || "$ctr" == *"vector"* ]]; then
                            if printf '%s\n' "$cleaned" | grep -qiE 'bad request|too large|structured metadata|limit'; then
                                echo "  ${CYN}ℹ${NC} Hint: Vector errors + 'Bad Request/Too Large' often mean log metadata exceeds Loki's max_structured_metadata_size (default 64k)." >> "$tmp_dir/$pod.log"
                                echo "  ${CYN}ℹ${NC}        Action: Increase 'max_structured_metadata_size' in Loki config (e.g., to 256k) or trim metadata in Vector VRL." >> "$tmp_dir/$pod.log"
                            fi
                        fi
                    fi
                fi
            done < <(printf '%s\n' "${ctrs[@]}")

            if [[ -n "$rc" && "$rc" -gt 0 ]]; then
                local ph
                ph=$(timeout 10s kubectl logs -n "$NS" "$pod" --previous --all-containers \
                        "${since_opt[@]}" --tail="$LOG_TAIL" 2>/dev/null \
                    | sed -E 's/\x1b\[[0-9;]*[a-zA-Z]//g' \
                    | grep -aiE "$ERROR_PATTERN" | grep -aviE "$ERROR_EXCLUDE" || true)
                if [[ -n "$ph" ]]; then
                    local cleaned=""
                    while IFS= read -r line; do
                        _is_severe_log "$line" || continue
                        cleaned+="$(_clean_log_line "$line")"$'\n'
                    done <<< "$ph"
                    if [[ -n "$cleaned" ]]; then
                        {
                            echo "  [previous] $(_shorten_pod_name "$pod")"
                            _print_grouped_errors "$cleaned"
                        } >> "$tmp_dir/$pod.log"
                        { printf '%s\n' "$cleaned" \
                            | grep -aoE 'Stream not found: [A-Za-z0-9_.:-]+' \
                            | sed -E 's/^Stream not found: //' ; } \
                            >> "$tmp_dir/$pod.missing-streams" 2>/dev/null || true
                    fi
                fi
            fi
        ) &
    done <<< "$pod_meta"
    wait

    if [[ -f "$tmp_dir/ttl_bug.flag" ]]; then
        summary_add 0 "ClickHouse TTL syntax error detected (Code 62). Active lists will grow indefinitely."
    fi

        if [[ -f "$tmp_dir/403_spam.list" ]]; then
        local spam_unique
        spam_unique=$(sort -u "$tmp_dir/403_spam.list" | wc -l)

        local spam_workloads
        spam_workloads=$(sort -u "$tmp_dir/403_spam.list" \
             | sed -E '
                s/-[a-z0-9]{8,10}-[a-z0-9]{5}$//;   # Deployment: <rs>-<hash(8-10)>-<rand(5)>
                s/-[a-z0-9]{5}$//;                  # DaemonSet: <name>-<rand(5)>
                s/-[0-9]+$//;                       # StatefulSet: <name>-<N>
            ' \
            | sort -u \
            | head -n 3 \
            | paste -sd ", " -)

        local total_403
        total_403=$(grep -h 'RBAC 403-spam' "$tmp_dir"/*.log 2>/dev/null \
            | awk '{for(i=1;i<=NF;i++) if ($i ~ /^[0-9]+$/) s+=$i} END{print s+0}')

        if (( spam_unique > 1 )); then
            summary_add 0 "$spam_unique pods (~$total_403 events) hit 403 Forbidden — same workload(s): $spam_workloads. RBAC misconfig for SA."
        else
            summary_add 1 "High volume of 403 Forbidden in $spam_unique pod(s) (~$total_403 events). Check RBAC permissions."
        fi
    fi

    if [[ -f "$tmp_dir/nats_leafnode_bug.flag" ]]; then
        summary_add 0 "NATS Leafnode dropped (Stale Connection / Slow Consumer). Data sync is frozen!"
        echo "  ${CYN}ℹ${NC} Hint: NATS may permanently drop leafnodes under load. Reconnecting requires a RESTART of the polling NATS process (usually nats-bridge)."
    fi

    if ls "$tmp_dir"/*.log >/dev/null 2>&1; then
        local uniq_pods
        uniq_pods=$(ls "$tmp_dir"/*.log | wc -l)
        cat "$tmp_dir"/*.log
        summary_add 1 "$uniq_pods pod(s) with errors in logs"
    else
        ok "no matching error lines in last $LOG_TAIL lines per pod"
    fi

    if ls "$tmp_dir"/*.missing-streams >/dev/null 2>&1; then
        while IFS= read -r _s; do
            [[ -n "$_s" ]] && MISSING_NATS_STREAMS+=("$_s")
        done < <(cat "$tmp_dir"/*.missing-streams 2>/dev/null | grep -v '^$' | sort -u)
    fi

    rm -rf "$tmp_dir" 2>/dev/null || true
    _TMP_DIR=""
    _end_timer
}

# Назначение:
#   Выводит последние 20 Warning-событий namespace.
check_events() {
    log_section "WARNING EVENTS (last 20)"

    local events_json
    events_json=$(_k8s_get events)

    local ev=""
    if [[ "$events_json" != "{}" ]]; then
        ev=$(printf '%s\n' "$events_json" | jq -r '
            [.items[] | select(.type == "Warning")] |
            sort_by(.lastTimestamp // .eventTime // .metadata.creationTimestamp // "") | .[-20:][] |
            "\(.lastTimestamp // .eventTime // "-")\t\(.count // 1)\t\(.involvedObject.name)\t\(.reason)\t\(.message)"
        ')
    fi

    # Насколько «нездоровы» поды в namespace (для контекста «нет событий»).
    local unhealthy=0
    local unhealthy_list=""
    local pods_json
    pods_json=$(_k8s_get pods)
    if [[ "$pods_json" != "{}" ]]; then
        local recent_restart_threshold="${EVENTS_UNHEALTHY_RESTARTS:-3}"
        unhealthy_list=$(printf '%s\n' "$pods_json" | jq -r --argjson th "$recent_restart_threshold" "
            [.items[]
             | select(.status.phase != \"Succeeded\")
             | select((.status.reason // \"\") != \"Evicted\")
             | select(
                 (.status.phase == \"Failed\" or .status.phase == \"Pending\")
                 or any(
                     ${_JQ_CS}[]?;
                     (.state.waiting.reason != null) or ((.restartCount // 0) >= \$th)
                 )
               )
             | .metadata.name
            ] | unique | .[]")
        if [[ -n "$unhealthy_list" ]]; then
            unhealthy=$(printf '%s\n' "$unhealthy_list" | grep -c .)
        fi
    fi

    if [[ -z "$ev" ]]; then
        if (( unhealthy > 0 )); then
            local preview more=""
            preview=$(printf '%s\n' "$unhealthy_list" | head -n 3 | paste -sd ',' - | sed 's/,/, /g')
            (( unhealthy > 3 )) && more=", +$(( unhealthy - 3 )) more"
            warn "no Warning events, but $unhealthy unhealthy pod(s) [$preview$more] — events may have expired (TTL 1h) or never created"
            summary_add 1 "no Warning events despite $unhealthy unhealthy pod(s) (events may have expired)"
        else
            ok "no Warning events"
        fi
        return
    fi

    while IFS=$'\t' read -r ts cnt obj reason msg; do
        printf '  %-22s %-4s %-42s %-22s %s\n' "$ts" "$cnt" "$(_shorten_pod_name "$obj")" "$reason" "$msg"
    done <<< "$ev"
    summary_add 1 "$(printf '%s\n' "$ev" | wc -l) recent warning event(s)"
}

# Назначение:
#   Определяет заполнение PVC через `df -h` в подах, монтирующих PVC.
# Вход:
#   $1 — JSON-вывод `kubectl get pods -o json`;
#   $2 — multiline-таблица PVC (имя\tphase\tvol\tstorage\tclass).
# Выход:
#   stdout — строки "pvc  pod  use%  mount" или сообщение о недоступности df.
_check_pvc_fill_via_df() {
    local pods_json="$1" out="$2"
    local shown=0
    while IFS=$'\t' read -r pvc _ _ _ _; do
        [[ -z "$pvc" ]] && continue

        # Найти первый под (кроме skip), который монтирует этот PVC,
        # и его mountPath. Используем jq, чтобы получить точку монтирования.
        local pod_name="" pod_mount=""
        while IFS=$'\t' read -r p m; do
            [[ -z "$p" || -z "$m" ]] && continue
            if [[ ! "$p" =~ $PVC_FILL_SKIP_PATTERN ]]; then
                pod_name="$p"; pod_mount="$m"; break
            fi
        done < <(printf '%s\n' "$pods_json" | jq -r --arg pvc "$pvc" '
            .items[] |
            select(any(.spec.volumes[]?; .persistentVolumeClaim.claimName == $pvc)) |
            . as $pod |
            (.spec.volumes[]? | select(.persistentVolumeClaim.claimName == $pvc)) as $vol |
            (.spec.containers[]?.volumeMounts[]? | select(.name == $vol.name) | .mountPath) as $mp |
            "\($pod.metadata.name)\t\($mp)"
        ')
        [[ -z "$pod_name" || -z "$pod_mount" ]] && continue

        local df_out
        df_out=$(timeout "${EXEC_TIMEOUT}s" kubectl exec -n "$NS" "$pod_name" -- df -h "$pod_mount" 2>/dev/null || true)
        [[ -z "$df_out" ]] && continue

        # df -h <path> выдаёт header + одну строку с файловой системой этого path
        printf '%s\n' "$df_out" | awk -v pvc="$pvc" -v pod="$pod_name" -v mp="$pod_mount" '
            NR > 1 && $5 ~ /%/ {
                printf "    %-45s %-40s %-8s %s\n", pvc, pod, $5, mp
            }
        '
        shown=1
    done <<< "$out"
    (( shown == 0 )) && echo "    (df -h unavailable: no shell/df in mounted pods, or pods skipped)"
}

# Назначение:
#   Выводит PVC namespace и подсвечивает те, что не в статусе Bound.
#   Находит orphaned PVC (не ссылается ни один под).
check_pvcs() {
    _start_timer
    log_section "PVC"

    local pvc_json
    pvc_json=$(_k8s_get pvc)
    if [[ "$pvc_json" == "{}" || "$(echo "$pvc_json" | jq '.items | length')" == "0" ]]; then
        echo "  (no PVCs)"; return
    fi

    local out
    out=$(printf '%s\n' "$pvc_json" | jq -r '
        .items[] |
        "\(.metadata.name)\t\(.status.phase // "-")\t\(.spec.volumeName // "-")\t\(.spec.resources.requests.storage // "-")\t\(.spec.storageClassName // "-")"
    ')

    printf '%s\n' "$out" | awk '
        {
            if (length($1) > w1) w1 = length($1);
            if (length($3) > w3) w3 = length($3);
            if (length($4) > w4) w4 = length($4);
            lines[NR] = $0
        }
        END {
            if (w1 < 10) w1 = 10;
            if (w3 < 20) w3 = 20;
            if (w4 < 4) w4 = 4;
            for (i = 1; i <= NR; i++) {
                n = split(lines[i], a, /[[:space:]]+/)
                printf "  %-*s %-10s %-*s   %-*s  %s\n", w1, a[1], a[2], w3, a[3], w4, a[4], a[5]
            }
        }
    '
    printf '%s\n' "$out" | awk '$2!="Bound" {print $1 "\t" $2}' | while IFS=$'\t' read -r pvc_name pvc_status; do
        echo "  ${YEL}⚠ $pvc_name status=$pvc_status${NC}"
    done

    local used pods_json
    pods_json=$(_k8s_get pods)
    used=$(printf '%s\n' "$pods_json" | jq -r '
        .items[] | (.spec.volumes // [])[] |
        select(.persistentVolumeClaim) | .persistentVolumeClaim.claimName
    ' | sort -u)

    local orphans=0
    while IFS= read -r line; do
        [[ -z "$line" ]] && continue
        local pvc; pvc=$(echo "$line" | awk '{print $1}')
        if ! grep -qx "$pvc" <<< "$used"; then
            echo "  ${CYN}ℹ${NC} $pvc — not referenced by any pod (orphaned or StatefulSet scaled to zero?)"
            orphans=1
            ORPHAN_PVC_NAMES+=("$pvc")
        fi
    done <<< "$out"

    if (( orphans == 0 )); then ok "no orphaned PVCs"
    else summary_add 1 "orphaned PVC: ${#ORPHAN_PVC_NAMES[@]}"; fi

    echo
    echo "  Fill level (kubelet_volume_stats, via API proxy):"
    local node_name raw_metrics found_stats=0
    local node_names first_node
    node_names=$(printf '%s\n' "$(_k8s_get nodes cluster)" | jq -r '.items[]?.metadata.name')
    first_node=$(printf '%s\n' "$node_names" | head -1)
    if [[ -n "$first_node" ]]; then
        if ! timeout "${METRICS_TIMEOUT}s" kubectl get --raw "/api/v1/nodes/${first_node}/proxy/metrics" >/dev/null 2>&1; then
            echo "    (kubelet metrics endpoint not reachable — skipping)"
            if (( CHECK_PVC_FILL )); then
                echo
                echo "  Fill level (df -h inside pods, --check-pvc-fill):"
                _check_pvc_fill_via_df "$pods_json" "$out"
            fi
            return
        fi
    fi

    while read -r node_name; do
        [[ -z "$node_name" ]] && continue
        raw_metrics=$(timeout "${METRICS_TIMEOUT}s" kubectl get --raw "/api/v1/nodes/${node_name}/proxy/metrics" 2>/dev/null || true)
        if [[ -n "$raw_metrics" ]]; then
            local stats_lines
                stats_lines=$(printf '%s\n' "$raw_metrics" | awk -v ns="$NS" '
                /^kubelet_volume_stats_(used|capacity)_bytes\{/ {
                    if (match($0, /namespace="[^"]+"/) == 0) next
                    ns_val = substr($0, RSTART+11, RLENGTH-12)
                    if (ns_val != ns) next
                    if (match($0, /persistentvolumeclaim="[^"]+"/) == 0) next
                    name = substr($0, RSTART+23, RLENGTH-24)
                    val = $NF
                    if (index($0, "capacity") > 0) cap[name] = val
                    else used[name] = val
                }
                END {
                    for (n in cap) {
                        if (cap[n] > 0) {
                            pct = int(used[n] * 100 / cap[n])
                            printf "    %-45s used=%.1fGi cap=%.1fGi use=%d%%\n",
                                n, used[n]/1024/1024/1024, cap[n]/1024/1024/1024, pct
                        }
                    }
                }
            ' | sort -u)
            if [[ -n "$stats_lines" ]]; then
                    printf '%s\n' "$stats_lines"
                    found_stats=1
            fi
        fi
    done <<< "$node_names"

    if (( found_stats == 0 )); then
        echo "    (kubelet_volume_stats_* not exported — StorageClass does not support NodeGetVolumeStats, e.g. local-path)"

        # Fallback: PV hostPath/local + nodeAffinity — куда идти ssh'ом
        local pv_json
        pv_json=$(_k8s_get pv cluster)

        # Один jq-проход: pv → path + node. Заменяет до 3 kubectl get pv на каждый PVC.
        declare -A _pv_path=() _pv_node=()
        while IFS=$'\t' read -r _n _p _nd; do
            [[ -z "$_n" ]] && continue
            _pv_path["$_n"]="$_p"
            _pv_node["$_n"]="$_nd"
        done < <(printf '%s\n' "$pv_json" | jq -r '
            .items[]? |
            "\(.metadata.name)\t\(.spec.hostPath.path // .spec.local.path // "")\t\(.spec.nodeAffinity.required.nodeSelectorTerms[0].matchExpressions[0].values[0] // "")"
        ' 2>/dev/null)

        local _pvc _pv _hp _node _pv_out=""
        while IFS=$'\t' read -r _pvc _pv; do
            [[ -z "$_pv" || "$_pv" == "-" ]] && continue
            _hp="${_pv_path[$_pv]:-}"
            [[ -z "$_hp" ]] && continue
            _node="${_pv_node[$_pv]:-}"
            _pv_out+="${_pvc}"$'\t'"${_hp}"$'\t'"${_node}"$'\n'
        done < <(printf '%s\n' "$out" | awk -F'\t' '{print $1 "\t" $3}')

        if [[ -n "$_pv_out" ]]; then
            echo
            echo "  Manual fill check (PV hostPath/local, ssh to node):"
            while IFS=$'\t' read -r _pvc _hp _node; do
                [[ -z "$_pvc" ]] && continue
                printf '    %s%s%s @ %s\n' "$CYN" "$_pvc" "$NC" "${_node%%.*}"
                printf '      df -h %s\n' "$_hp"
                printf '      du -sh %s\n' "$_hp"
            done <<< "$_pv_out"
        fi

        if (( CHECK_PVC_FILL )); then
            echo
            echo "  Fill level (df -h inside pods, --check-pvc-fill):"
            _check_pvc_fill_via_df "$pods_json" "$out"
        fi
    fi

    _end_timer
}

# Назначение:
#   Проверяет orphaned ConfigMap и Secret в namespace.
check_orphaned_configs() {
    _start_timer
    log_section "ORPHANED CONFIGMAP / SECRET"

    local cm_refs sec_refs
    cm_refs=$(_collect_cm_refs)
    sec_refs=$(_collect_secret_refs)

    # --- ConfigMaps ---
    local cm_orphans_count=0
    local cm_json
    cm_json=$(_k8s_get configmaps)
    if [[ -n "$cm_json" ]]; then
        local cm_orphans
        cm_orphans=$(printf '%s' "$cm_json" | jq -r \
            --arg refs "$cm_refs" --arg skip "$ORPHAN_SKIP_PATTERN" '
            ($refs | split("\n") | map(select(. != ""))) as $used |
            .items[] |
            select(.metadata.name != "kube-root-ca.crt") |
            select(.metadata.name | test($skip) | not) |
            select(.metadata.name as $n | $used | index($n) | not) |
            (.metadata.labels // {}) as $l |
            select(
                ($l | has("grafana_dashboard") | not) and
                ($l | has("grafana_datasource") | not) and
                ($l | has("prometheus_rule") | not)
            ) |
            .metadata.name
        ')

        # Отдельный счётчик operator-managed (исключённых из orphaned)
        local cm_op_managed
        cm_op_managed=$(printf '%s' "$cm_json" | jq -r \
            --arg refs "$cm_refs" --arg skip "$ORPHAN_SKIP_PATTERN" '
            ($refs | split("\n") | map(select(. != ""))) as $used |
            [.items[] |
            select(.metadata.name != "kube-root-ca.crt") |
            select(.metadata.name | test($skip) | not) |
            select(.metadata.name as $n | $used | index($n) | not) |
            (.metadata.labels // {}) as $l |
            select(
                ($l | has("grafana_dashboard")) or
                ($l | has("grafana_datasource")) or
                ($l | has("prometheus_rule"))
            )] | length
        ')

        # При выводе, после списка реальных orphaned:
        if [[ -n "$cm_op_managed" && "$cm_op_managed" -gt 0 ]]; then
            echo "  ${CYN}ℹ${NC} ($cm_op_managed ConfigMap(s) with grafana_dashboard/prometheus_rule labels suppressed — operator-managed)"
        fi

        if [[ -n "$cm_orphans" ]]; then
            local total_orphans hidden
            total_orphans=$(echo "$cm_orphans" | wc -l)
            hidden=$(echo "$cm_orphans" | grep -cE -- '-env$|-files$|-global$|-secret$' || true)
            local visible=$(( total_orphans - hidden ))
            if (( visible > 0 )); then
                echo "$cm_orphans" | grep -vE -- '-env$|-files$|-global$|-secret$' | while read -r cm; do
                    echo "  ${CYN}ℹ${NC} configmap/$cm — not referenced (orphaned?)"
                done
            fi
            if (( hidden > 0 )); then
                echo "  ${CYN}ℹ${NC} ($hidden ConfigMaps with suffix -env/-files/-global/-secret suppressed)"
            fi
            cm_orphans_count=$visible
        fi
    fi

    # --- Secrets ---
    local sec_orphans_count=0
    local sec_json
    sec_json=$(_k8s_get secrets)
    if [[ -n "$sec_json" ]]; then
        local sec_orphans
        sec_orphans=$(printf '%s' "$sec_json" | jq -r \
            --arg refs "$sec_refs" --arg skip "$ORPHAN_SKIP_PATTERN" '
            ($refs | split("\n") | map(select(. != ""))) as $used |
            .items[] |
            select(.type != "kubernetes.io/service-account-token") |
            select(.metadata.name | startswith("sh.helm.release.v1.") | not) |
            select(.metadata.name | test($skip) | not) |
            select(.metadata.name as $n | $used | index($n) | not) |
            (.metadata.labels // {}) as $l |
            select(
                ($l | has("grafana_datasource") | not) and
                ($l | has("prometheus_rule") | not)
            ) |
            .metadata.name
        ')

        local sec_op_managed
        sec_op_managed=$(printf '%s' "$sec_json" | jq -r \
            --arg refs "$sec_refs" --arg skip "$ORPHAN_SKIP_PATTERN" '
            ($refs | split("\n") | map(select(. != ""))) as $used |
            [.items[] |
            select(.type != "kubernetes.io/service-account-token") |
            select(.metadata.name | startswith("sh.helm.release.v1.") | not) |
            select(.metadata.name | test($skip) | not) |
            select(.metadata.name as $n | $used | index($n) | not) |
            (.metadata.labels // {}) as $l |
            select(
                ($l | has("grafana_datasource")) or
                ($l | has("prometheus_rule"))
            )] | length
        ')

        if [[ -n "$sec_orphans" ]]; then
            while IFS= read -r s; do
                [[ -z "$s" ]] && continue
                echo "  ${CYN}ℹ${NC} secret/$s — not referenced (orphaned?)"
                sec_orphans_count=$(( sec_orphans_count + 1 ))
            done <<< "$sec_orphans"
        else
            ok "no orphaned Secrets"
        fi

        if [[ -n "$sec_op_managed" && "$sec_op_managed" -gt 0 ]]; then
            echo "  ${CYN}ℹ${NC} ($sec_op_managed Secret(s) with grafana_datasource/prometheus_rule labels suppressed — operator-managed)"
        fi
    fi

    local total_orphans=$(( cm_orphans_count + sec_orphans_count ))
    (( total_orphans > 0 )) && summary_add 1 "orphaned ConfigMap/Secret: $total_orphans"

    _end_timer
}

# Назначение:
#   Проверяет используемые ConfigMap/Secret на пустоту.
check_empty_configs() {
    log_section "EMPTY CONFIGMAPS / SECRETS (referenced but empty)"

    local pod_specs
    pod_specs=$(_k8s_get pods)

    local used_cms used_secs
    used_cms=$(echo "$pod_specs" | jq -r '
        .items[] | (
            ((.spec.volumes // [])[]? | select(.configMap) | .configMap.name),
            (((.spec.containers // []) + (.spec.initContainers // []))[]? | .envFrom[]?.configMapRef.name),
            (((.spec.containers // []) + (.spec.initContainers // []))[]? | .env[]?.valueFrom?.configMapKeyRef.name)
        ) | select(. != null)
    ' | sort -u)
    used_secs=$(echo "$pod_specs" | jq -r '
        .items[] | (
            ((.spec.volumes // [])[]? | select(.secret) | .secret.secretName),
            (((.spec.containers // []) + (.spec.initContainers // []))[]? | .envFrom[]?.secretRef.name),
            (((.spec.containers // []) + (.spec.initContainers // []))[]? | .env[]?.valueFrom?.secretKeyRef.name),
            ((.spec.imagePullSecrets // [])[]? | .name)
        ) | select(. != null)
    ' | sort -u)

    local found=0

    # --- ConfigMaps ---
    if [[ -n "$used_cms" ]]; then
        local cm_json
        cm_json=$(_k8s_get configmaps)
        if [[ -n "$cm_json" ]]; then
            local empties
            empties=$(printf '%s' "$cm_json" | jq -r \
                --arg refs "$used_cms" --arg skip "$EMPTY_SKIP_PATTERN" '
                ($refs | split("\n") | map(select(. != ""))) as $used |
                .items[] |
                select(.metadata.name as $n | $used | index($n)) |
                select(.metadata.name | test($skip) | not) |
                select(((.data // {}) | length) == 0 and ((.binaryData // {}) | length) == 0) |
                "configmap/\(.metadata.name) — referenced but has no data"
            ')
            if [[ -n "$empties" ]]; then found=1; while read -r line; do echo "  ${YEL}⚠ $line${NC}"; done <<< "$empties"; fi
        fi
    fi

    # --- Secrets ---
    if [[ -n "$used_secs" ]]; then
        local sec_json
        sec_json=$(_k8s_get secrets)
        if [[ -n "$sec_json" ]]; then
            local empties
            empties=$(printf '%s' "$sec_json" | jq -r --arg refs "$used_secs" --arg skip "$EMPTY_SKIP_PATTERN" '
                ($refs | split("\n") | map(select(. != ""))) as $used |
                .items[] |
                select(.metadata.name as $n | $used | index($n)) |
                select(.metadata.name | test($skip) | not) |
                select(.type != "kubernetes.io/service-account-token") |
                select(.metadata.name | startswith("sh.helm.release.") | not) |
                select(((.data // {}) | length) == 0) |
                "secret/\(.metadata.name) — referenced but has no data (type=\(.type // "Opaque"))"
            ')
            if [[ -n "$empties" ]]; then found=1; while read -r line; do echo "  ${YEL}⚠ $line${NC}"; done <<< "$empties"; fi
        fi
    fi

    if (( found == 0 )); then ok "no empty referenced ConfigMaps/Secrets"
    else summary_add 0 "referenced but empty ConfigMap/Secret detected"; fi
}

# Назначение:
#   Проверяет, что у каждого Service есть хотя бы один endpoint.
check_endpoints() {
    _start_timer
    log_section "SERVICES / ENDPOINTS"

    local endpoints_json
    endpoints_json=$(_k8s_get endpoints)
    local no_eps
    no_eps=$(printf '%s\n' "$endpoints_json" | jq -r '
        .items[] | select((.subsets // []) | length == 0) | .metadata.name
    ')
    [[ -z "$no_eps" ]] && { ok "all services have endpoints"; return; }

    local services_json deployments_json statefulsets_json
    services_json=$(_k8s_get services)
    deployments_json=$(_k8s_get deployments)
    statefulsets_json=$(_k8s_get statefulsets)

    # Один jq-проход: svc → type + признак наличия selector.
    declare -A _svc_type=() _svc_sel=()
    while IFS=$'\t' read -r _n _t _s; do
        [[ -z "$_n" ]] && continue
        _svc_type["$_n"]="$_t"
        _svc_sel["$_n"]="$_s"
    done < <(printf '%s\n' "$services_json" | jq -r '
        .items[]? |
        "\(.metadata.name)\t\(.spec.type // "?")\t\(if ((.spec.selector // {}) | length) > 0 then 1 else 0 end)"
    ' 2>/dev/null)

    # Имена workload'ов: один jq на тип вместо kubectl get deploy,sts на каждый svc.
    declare -A _wl_names=()
    while IFS= read -r _n; do
        [[ -z "$_n" ]] && continue
        _wl_names["$_n"]=1
    done < <(
        printf '%s\n' "$deployments_json"  | jq -r '.items[]?.metadata.name' 2>/dev/null
        printf '%s\n' "$statefulsets_json" | jq -r '.items[]?.metadata.name' 2>/dev/null
    )

    local orphaned_svcs=0
    local orphaned_list=""
    while IFS= read -r svc; do
        [[ -z "$svc" ]] && continue
        local svc_type="${_svc_type[$svc]:-?}"
        local has_sel="${_svc_sel[$svc]:-0}"
        if [[ "$svc_type" == "ExternalName" ]]; then
            continue
        elif (( has_sel == 0 )); then
            echo "  ${CYN}ℹ${NC} svc/$svc — selector-less, no endpoints (managed manually?)"
        else
            if [[ -z "${_wl_names[$svc]+x}" ]]; then
                orphaned_list+="$svc"$'\n'
                NO_ENDPOINT_SVCS+=("$svc")
                orphaned_svcs=$(( orphaned_svcs + 1 ))
            else
                err "svc/$svc — has workload but no ready pods (check probes/logs)"
                NO_ENDPOINT_SVCS+=("$svc")
            fi
        fi
    done <<< "$no_eps"

    local total_no_eps=${#NO_ENDPOINT_SVCS[@]}
    local real_no_eps=$(( total_no_eps - orphaned_svcs ))

    if (( orphaned_svcs > 0 )); then
        if (( orphaned_svcs <= 5 )); then
            while IFS= read -r s; do
                [[ -z "$s" ]] && continue
                echo "  ${CYN}ℹ${NC} svc/$s — no endpoints. (ORPHANED: matching workload not found, safe to delete)"
            done <<< "$orphaned_list"
        else
            echo "  ${CYN}ℹ${NC} $orphaned_svcs orphaned Service(s) (no matching workload, safe to delete):"
            printf '%s\n' "$orphaned_list" | grep -v '^$' | head -n 3 | sed 's/^/      /'
            printf '      ... and %d more\n' "$(( orphaned_svcs - 3 ))"
        fi
        summary_add 1 "orphaned Service(s) (no matching workload): $orphaned_svcs"
    fi
    (( real_no_eps > 0 )) && summary_add 1 "$real_no_eps service(s) without endpoints (workload exists, but no ready pods)"

    _end_timer
}

# Назначение:
#   Показывает Ingress'ы: host → backend, подсветка если backend без endpoints.
check_ingress() {
    log_section "INGRESS"

    local json
    json=$(_k8s_get ingress)
    [[ "$json" == "{}" ]] && return

    local total
    total=$(echo "$json" | jq '.items | length')
    (( total == 0 )) && { echo "  (no Ingress)"; return; }

    local ingress_list
    ingress_list=$(printf '%s\n' "$json" | jq -r '
        .items[] |
        .metadata.name as $n |
        .spec.rules[]? |
        (.host // "*") as $h |
        (.http.paths[]? |
            "\($h)\t\(.path // "/")\t\(.backend.service.name // .backend.serviceName // "?")\t\(.backend.service.port.number // .backend.servicePort // "?")"
        ) // empty
    ' | sort -u)

    local endpoints_json
    endpoints_json=$(_k8s_get endpoints)

    declare -A _ep_has=()
    while IFS=$'\t' read -r _svc _has; do
        [[ -z "$_svc" ]] && continue
        _ep_has["$_svc"]="$_has"
    done < <(printf '%s\n' "$endpoints_json" | jq -r '
        .items[]? |
        "\(.metadata.name)\t\(if ([.subsets[]?.addresses[]?] | length) > 0 then 1 else 0 end)"
    ' 2>/dev/null)

    local no_ep_count=0
    local max_path=20
    while IFS=$'\t' read -r _h _p _s _; do
        [[ -z "$_s" || "$_s" == "?" ]] && continue
        (( ${#_p} > max_path )) && max_path=${#_p}
    done <<< "$ingress_list"

    while IFS=$'\t' read -r host path svc port; do
        [[ -z "$svc" || "$svc" == "?" ]] && continue
        local status_icon="✔" status_color="$GRN"
        local status_text=""
        if [[ "${_ep_has[$svc]:-0}" != "1" ]]; then
            status_icon="✖"
            status_color="$RED"
            status_text=" (no endpoints)"
            (( no_ep_count++ )) || true
        fi
        printf '  %s%s %-30s %-*s → %-25s%s%s\n' "$status_color" "$status_icon" "$host" "$max_path" "$path" "${svc}:${port}" "$status_text" "$NC"
    done <<< "$ingress_list"
    (( no_ep_count > 0 )) && summary_add 1 "$no_ep_count Ingress backend(s) without endpoints"
}

# Назначение:
#   Находит совпадения UUID в именах orphaned PVC и Service без endpoints.
check_cross_refs() {
    log_section "CROSS-REFERENCES"

    if (( ${#ORPHAN_PVC_NAMES[@]} == 0 || ${#NO_ENDPOINT_SVCS[@]} == 0 )); then
        echo "  (no cross-references to check)"
        return
    fi

    local uuid_re='[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}'
    local pvc svc pvc_uuid svc_uuid

    # Группируем по UUID: для каждого собираем PVC и svc, чтобы вывести одним блоком.
    declare -A uuid_to_pvcs=()
    declare -A uuid_to_svcs=()

    for pvc in "${ORPHAN_PVC_NAMES[@]}"; do
        pvc_uuid=$(echo "$pvc" | grep -oE "$uuid_re" | head -1)
        [[ -z "$pvc_uuid" ]] && continue
        uuid_to_pvcs[$pvc_uuid]+="        pvc: $pvc"$'\n'
    done

    for svc in "${NO_ENDPOINT_SVCS[@]}"; do
        svc_uuid=$(echo "$svc" | grep -oE "$uuid_re" | head -1)
        [[ -z "$svc_uuid" ]] && continue
        uuid_to_svcs[$svc_uuid]+="        svc: $svc"$'\n'
    done

    local matches=0
    local match_list=""
    for pvc_uuid in "${!uuid_to_pvcs[@]}"; do
        if [[ -n "${uuid_to_svcs[$pvc_uuid]:-}" ]]; then
            matches=$(( matches + 1 ))
            match_list+="    $pvc_uuid"$'\n'
            match_list+="${uuid_to_pvcs[$pvc_uuid]}"
            match_list+="${uuid_to_svcs[$pvc_uuid]}"
        fi
    done

    if (( matches == 0 )); then
        echo "  (no matching UUIDs between orphaned PVCs and empty Services)"
    else
        echo "  ${CYN}ℹ${NC} $matches UUID(s) match between orphaned PVCs and empty Services (leftovers of removed workloads):"
        printf '%s' "$match_list"
        summary_add 1 "orphaned PVC ↔ svc without endpoints matched by UUID: $matches UUID(s)"
    fi
}

# ============================ CHECKS: DB & MQ ================================

# Назначение:
#   Проверяет PostgreSQL: pg_isready + таблицы из DB_CHECKS.
#   Ошибки классифицируются:
#     - "database does not exist" → info (пропуск, не в SUMMARY);
#     - "relation does not exist" → warning (если не помечена как опциональная '?');
#     - любая другая ошибка → critical.
check_postgres() {
    _start_timer
    log_section "POSTGRESQL"

    if (( IS_EVO_NS == 0 )); then
        printf '  %sℹ%s PostgreSQL not detected in this namespace (not an EVO namespace?, skip)\n' "$CYN" "$NC"
        return
    fi

    local resolved
    resolved=$(_resolve_pod "$POSTGRES_POD" '^(postgresql|postgres|pg)(-[a-z]+)?-0$')
    if [[ -z "$resolved" ]]; then
        warn "pod $POSTGRES_POD not found, no auto-detect match"
        summary_add 1 "PostgreSQL pod not found"
        return
    fi
    if [[ "$resolved" != "$POSTGRES_POD" ]]; then
        printf '  %sⓘ%s auto-detected: %s (POSTGRES_POD was '\''%s'\'')\n' "$CYN" "$NC" "$resolved" "$POSTGRES_POD"
        POSTGRES_POD="$resolved"
    fi
    
    local pg_result
    pg_result=$(_run_pg_isready "$POSTGRES_POD")
    if [[ "$pg_result" == "ok" ]]; then
        ok "pg_isready = OK"
    else
        local reason="${pg_result#fail:}"
        local pg_svc="postgresql"
        local ep_pods endpoints_json
        endpoints_json=$(_k8s_get endpoints)
        ep_pods=$(printf '%s\n' "$endpoints_json" | jq -r \
            --arg svc "$pg_svc" \
            '.items[] | select(.metadata.name==$svc) | .subsets[]?.addresses[]?.ip' | head -1)
        if [[ -n "$ep_pods" ]]; then
            warn "pg_isready failed ($reason), но endpoints svc/$pg_svc = $ep_pods"
            warn "  → Postgres под Ready, но не принимает соединения. Проверьте логи:"
            warn "    kubectl logs -n $NS $POSTGRES_POD --tail=50"
        else
            err "pg_isready failed ($reason); svc/$pg_svc не имеет endpoints"
        fi
        summary_add 0 "PostgreSQL not reachable"
        return
    fi
    
    # Если DB_CHECKS пуст — показать список БД и их размеры
    if (( ${#DB_CHECKS[@]} == 0 )); then
        echo
        echo "  Databases (size):"
        local dbs_out
        dbs_out=$(_run_psql "$POSTGRES_POD" postgres "
            SELECT datname || E'\t' || pg_size_pretty(pg_database_size(datname))
            FROM pg_database 
            WHERE datistemplate = false
            ORDER BY pg_database_size(datname) DESC;
        " 2>/dev/null)
        if [[ -n "$dbs_out" ]]; then
            printf '%s\n' "$dbs_out" | awk -F'\t' '{printf "    %-30s %s\n", $1, $2}'
        else
            warn "cannot list databases (psql failed)"
        fi
        return
    fi

    local fail_count=0 warn_count=0 skip_count=0

    for check in "${DB_CHECKS[@]}"; do
        [[ -z "$check" ]] && continue
        local db="${check%%:*}"
        local tables="${check#*:}"

        IFS=',' read -ra tlist <<< "$tables"
        for t in "${tlist[@]}"; do
            local optional=0
            if [[ "$t" == \?* ]]; then
                optional=1
                t="${t#\?}"
            fi

            local cnt
            if cnt=$(_run_psql "$POSTGRES_POD" "$db" "SELECT COUNT(*) FROM \"$t\";"); then
                ok "$db.$t rows=$cnt"
            else
                local err_text
                err_text=$(printf '%s\n' "$cnt" | head -n 1 | cut -c1-200)

                if [[ "$err_text" == *"database \"$db\" does not exist"* ]]; then
                    printf '  %sℹ%s %-45s skipped (database not present in this environment)\n' "$CYN" "$NC" "$db"
                    skip_count=$(( skip_count + 1 ))
                elif [[ "$err_text" == *"relation \"$t\" does not exist"* ]]; then
                    if (( optional )); then
                        printf '  %sℹ%s %-45s skipped (table not present, marked optional)\n' "$CYN" "$NC" "$db.$t"
                        skip_count=$(( skip_count + 1 ))
                    else
                        err "$db.$t: relation \"$t\" does not exist (migration not applied or typo in config?)"
                        summary_add 1 "PostgreSQL: ${db}.${t} missing (expected by config)"
                        warn_count=$(( warn_count + 1 ))
                    fi
                elif [[ "$err_text" == *"permission denied"* ]]; then
                    err "$db.$t: permission denied for user '$POSTGRES_USER'"
                    summary_add 0 "PostgreSQL: ${db}.${t} — permission denied"
                    fail_count=$(( fail_count + 1 ))
                else
                    err "$db.$t query failed: ${err_text:-unknown error}"
                    summary_add 0 "PostgreSQL: ${db}.${t} query failed"
                    fail_count=$(( fail_count + 1 ))
                fi
            fi
        done
    done

    if (( fail_count > 0 )); then
        summary_add 0 "PostgreSQL: $fail_count check(s) failed"
    fi

    _end_timer
}

# Назначение:
#   Проверяет endpoints сервисов NATS.
# Вход:
#   $1 — имя пода NATS.
_check_nats_endpoints() {
    local nats_pod="$1"
    local endpoints_json ep_pods="" found_svc=""
    endpoints_json=$(_k8s_get endpoints)

    local svc_candidates=()
    if [[ "$nats_pod" =~ ^(.+)-[0-9]+$ ]]; then
        svc_candidates+=("${BASH_REMATCH[1]}")
    fi
    svc_candidates+=("nats-main" "nats-space" "nats" "nats-bridge")

    local svc
    for svc in "${svc_candidates[@]}"; do
        ep_pods=$(printf '%s\n' "$endpoints_json" | jq -r --arg svc "$svc" \
            '.items[] | select(.metadata.name == $svc) | .subsets[]?.addresses[]?.ip' | head -1)
        if [[ -n "$ep_pods" ]]; then
            found_svc="$svc"
            break
        fi
    done

    if [[ -n "$ep_pods" ]]; then
        ok "endpoints svc/$found_svc = $ep_pods (K8s видит под как Ready)"
    else
        err "no NATS endpoints found in any of: ${svc_candidates[*]}"
        summary_add 0 "NATS endpoints missing"
    fi
}

# Назначение:
#   Сравнивает resources пода NATS с рекомендуемыми (NATS_RECOMMENDED_*)
#   и проверяет GOMEMLIMIT относительно memory limit.
# Вход:
#   $1 — имя пода NATS.
_check_nats_resources() {
    local nats_pod="$1"
    local pods_json
    pods_json=$(_k8s_get pods)

    local nats_info
    nats_info=$(_jq_pod_by_name "$pods_json" "$nats_pod" | jq -r '
        .spec.containers[] |
        [
            (.resources.requests.cpu // "-"),
            (.resources.limits.cpu // "-"),
            (.resources.requests.memory // "-"),
            (.resources.limits.memory // "-"),
            ([.env[]? | select(.name == "GOMEMLIMIT") | .value] | first // "")
        ] | @tsv
    ' | head -1)

    local req_cpu lim_cpu req_mem lim_mem gomemlimit
    IFS=$'\t' read -r req_cpu lim_cpu req_mem lim_mem gomemlimit <<< "$nats_info"

    if [[ -n "$req_cpu" || -n "$lim_cpu" || -n "$req_mem" || -n "$lim_mem" ]]; then
        local cpu_val mem_val
        cpu_val=$(cpu_to_milli "$lim_cpu")
        mem_val=$(mem_to_mi "$lim_mem")
        [[ -z "$cpu_val" || "$cpu_val" == "0" ]] && cpu_val=$(cpu_to_milli "$req_cpu")
        [[ -z "$mem_val" || "$mem_val" == "0" ]] && mem_val=$(mem_to_mi "$req_mem")

        if [[ -n "$cpu_val" && "$cpu_val" -lt $((NATS_RECOMMENDED_CPU * 1000)) ]] || \
           [[ -n "$mem_val" && "$mem_val" -lt "$NATS_RECOMMENDED_MEM_MI" ]]; then
            warn "NATS resources (${cpu_val}m CPU / ${mem_val}Mi RAM) below recommended (${NATS_RECOMMENDED_CPU} CPU / ${NATS_RECOMMENDED_MEM_MI}Mi RAM)."
            warn "  → May cause 'took too long' errors and probe timeouts."
            summary_add 1 "NATS resources below recommended (${cpu_val}m/${mem_val}Mi) — risk of 'took too long'"
        fi

        if [[ -n "$mem_val" && "$mem_val" -gt 0 ]]; then
            if [[ -z "$gomemlimit" ]]; then
                warn "NATS pod has a memory limit (${mem_val}Mi), but no GOMEMLIMIT env set."
                warn "  → Risk of OOM due to pagecache accounting. Set GOMEMLIMIT to ~80% of the limit."
                summary_add 1 "NATS missing GOMEMLIMIT env (OOM risk)"
            else
                local go_mem_mi=0
                if [[ "$gomemlimit" =~ ^([0-9]+)([A-Za-z]+)?$ ]]; then
                    local num="${BASH_REMATCH[1]}"
                    local unit="${BASH_REMATCH[2]:-}"
                    case "$unit" in
                        Gi|GiB) go_mem_mi=$(( num * 1024 )) ;;
                        Mi|MiB) go_mem_mi=$num ;;
                        Ki|KiB) go_mem_mi=$(( num / 1024 )) ;;
                        "") go_mem_mi=$(( num / 1024 / 1024 )) ;;
                        *) go_mem_mi=0 ;;
                    esac
                fi
                if [[ -n "$go_mem_mi" && "$go_mem_mi" -gt 0 && "$mem_val" -gt 0 ]]; then
                    local pct=$(( go_mem_mi * 100 / mem_val ))
                    if (( pct > 95 )); then
                        warn "NATS GOMEMLIMIT (${gomemlimit}) is >95% of memory limit (${mem_val}Mi)."
                        summary_add 1 "NATS GOMEMLIMIT too close to limit (OOM risk)"
                    fi
                fi
            fi
        fi
    fi
}

# Назначение:
#   Проверяет изнутри пода monitoring /varz и клиентский порт NATS.
# Вход:
#   $1 — имя пода NATS.
_check_nats_connectivity() {
    local nats_pod="$1"
    local wget_ok=0
    if timeout "${EXEC_TIMEOUT}s" kubectl exec -n "$NS" "$nats_pod" -- \
        wget -qO- "http://127.0.0.1:${NATS_HTTP_PORT}/varz" >/dev/null 2>&1; then
        ok "monitoring :$NATS_HTTP_PORT /varz = OK"
        wget_ok=1
    elif timeout "${EXEC_TIMEOUT}s" kubectl exec -n "$NS" "$nats_pod" -- \
        /bin/sh -c 'command -v wget || command -v curl || command -v nc' >/dev/null 2>&1; then
        warn "monitoring :$NATS_HTTP_PORT /varz = unreachable (wget/curl/nc есть, но порт закрыт)"
        summary_add 1 "NATS monitoring port unreachable"
    else
        printf '  %sℹ%s monitoring :%s /varz — skipped (image без wget/curl/nc — distroless)\n' "$CYN" "$NC" "$NATS_HTTP_PORT"
    fi

    if (( wget_ok )); then
        local cp_ok=0
        if timeout "${EXEC_TIMEOUT}s" kubectl exec -n "$NS" "$nats_pod" -- \
            bash -c "echo > /dev/tcp/127.0.0.1/${NATS_CLIENT_PORT}" >/dev/null 2>&1; then
            cp_ok=1
        elif timeout "${EXEC_TIMEOUT}s" kubectl exec -n "$NS" "$nats_pod" -- \
            nc -z -w 2 127.0.0.1 "${NATS_CLIENT_PORT}" >/dev/null 2>&1; then
            cp_ok=1
        fi
        if (( cp_ok )); then ok "client port :$NATS_CLIENT_PORT = open"
        else warn "client port :$NATS_CLIENT_PORT — cannot check (no bash/nc in image)"; fi
    fi
}

# Назначение:
#   Проверяет NATS: endpoints, monitoring port, client port.
check_nats() {
    _start_timer
    log_section "NATS"

    if (( IS_EVO_NS == 0 )); then
        printf '  %sℹ%s NATS not detected in this namespace (not an EVO namespace?, skip)\n' "$CYN" "$NC"
        return
    fi

    local resolved
    resolved=$(_resolve_pod "$NATS_POD" '^nats-main-0$')
    [[ -z "$resolved" ]] && resolved=$(_resolve_pod "$NATS_POD" '^nats-space-0$')
    [[ -z "$resolved" ]] && resolved=$(_resolve_pod "$NATS_POD" '^nats(-[a-z]+)?-0$')
    [[ -z "$resolved" ]] && resolved=$(_resolve_pod "$NATS_POD" '^nats-[a-z0-9]+-[a-z0-9]+$')
    
    if [[ -z "$resolved" ]]; then
        warn "pod $NATS_POD not found, no auto-detect match"
        summary_add 1 "NATS pod not found"
        return
    fi
    if [[ "$resolved" != "$NATS_POD" ]]; then
        printf '  %sⓘ%s auto-detected: %s (NATS_POD was '\''%s'\'')\n' "$CYN" "$NC" "$resolved" "$NATS_POD"
        NATS_POD="$resolved"
    fi

    _check_nats_endpoints "$NATS_POD"
    _check_nats_resources "$NATS_POD"
    _check_nats_connectivity "$NATS_POD"

    _end_timer
}

# Назначение:
#   Проверяет состояние Leafnode через NATS monitoring API (:8222/leafz).
#   Выявляет "stale" (залипшие) соединения, которые не восстановятся без рестарта.
check_nats_leafnodes() {
    log_section "NATS LEAFNODES"

    if (( IS_EVO_NS == 0 )); then
        printf '  %sℹ%s NATS not detected in this namespace (not an EVO namespace?, skip)' "$CYN" "$NC"
        return
    fi

    local pods_json box_pod cm_json
    pods_json=$(_k8s_get pods)
    cm_json=$(_k8s_get configmaps)
    box_pod=$(printf '%s' "$pods_json" | jq -r '.items[].metadata.name' | grep -E 'nats-.*-box' | head -n1)

    if [[ -z "$box_pod" ]]; then
        printf '  %sℹ%s NATS box pod not found, leafnode checks skipped (requires nats-box with curl)\n' "$CYN" "$NC"
        return
    fi

    local servers=("nats-main" "nats-space" "nats-bridge")
    local found_issues=0
    local leaf_found=0

    for srv in "${servers[@]}"; do
        # Пытаемся достучаться до /leafz внутри пода nats-box
        local json_out
        # Сначала пробуем wget (чаще есть в nats-box)
        json_out=$(timeout "${EXEC_TIMEOUT}s" kubectl exec -n "$NS" "$box_pod" -- \
            wget -qO- "http://${srv}:8222/leafz" 2>/dev/null || true)
        if [[ -z "$json_out" ]]; then
            json_out=$(timeout "${EXEC_TIMEOUT}s" kubectl exec -n "$NS" "$box_pod" -- \
                curl -sf "http://${srv}:8222/leafz" 2>/dev/null || true)
        fi
        if [[ -z "$json_out" ]]; then
            # Fallback: nats CLI (есть в nats-box даже когда нет wget/curl)
            json_out=$(timeout "${EXEC_TIMEOUT}s" kubectl exec -n "$NS" "$box_pod" -- \
                nats server report leafnodes -j -s "${srv}:4222" 2>/dev/null || true)
        fi

        if [[ -n "$json_out" ]]; then
            leaf_found=1
            # Парсим JSON: ищем stale: true
            local leaf_count stale_count
            leaf_count=$(printf '%s' "$json_out" | jq '[.[].leafnodes[]?] | length' 2>/dev/null || echo 0)
            stale_count=$(printf '%s' "$json_out" | jq '[.[].leafnodes[]? | select(.stale == true)] | length' 2>/dev/null || echo 0)

            if (( stale_count > 0 )); then
                err "$srv: $stale_count stale leafnode connection(s) out of $leaf_count!"
                                printf '%s' "$json_out" | jq -r '.[].leafnodes[]? | select(.stale == true) | "        - stale leaf to \(.name) (\(.ip):\(.port))"'
                found_issues=1
            else
                ok "$srv: $leaf_count leafnode connection(s), all healthy"
            fi
        fi
    done

    if (( ! leaf_found )); then
        printf '  %sℹ%s no leafnode data available (wget/curl missing in nats-box or /leafz unreachable)\n' "$CYN" "$NC"
    fi

    if (( found_issues > 0 )); then
        summary_add 0 "NATS: stale leafnode connections found (data sync frozen, restart nats required)"
        echo "    ${CYN}ℹ${NC} Hint: Leafnode is stale, it will not recover without a restart of the polling node (ref: NATS article)."
    fi

    # Проверить, что nats-bridge имеет remotes к nats-main и nats-space
    local bridge_cfg
    bridge_cfg=$(printf '%s' "$cm_json" | jq -r '.items[] | select(.metadata.name == "nats-bridge-config") | .data["nats.conf"] // empty' 2>/dev/null || true)
    if [[ -n "$bridge_cfg" ]]; then
        local has_main=0 has_space=0
        printf '%s' "$bridge_cfg" | grep -q 'nats-main' && has_main=1
        printf '%s' "$bridge_cfg" | grep -q 'nats-space' && has_space=1
        if (( ! has_main )); then
            err "nats-bridge-config: no remote to nats-main"
            summary_add 0 "nats-bridge not connected to nats-main (leafnode remote missing)"
        fi
        if (( ! has_space )); then
            err "nats-bridge-config: no remote to nats-space"
            summary_add 0 "nats-bridge not connected to nats-space (leafnode remote missing)"
        fi
    fi
}

# Назначение:
#   Проверяет состояние JetStream: наличие стримов и KV-бакетов, их переполнение.
#   Использует под nats-main-box / nats-space-box.
# Примечание:
#   Использует LC_ALL=C для корректной обработки UTF-8-разделителей в выводе nats CLI.
check_nats_jetstream() {
    _start_timer
    log_section "NATS JETSTREAM"

    if (( IS_EVO_NS == 0 )); then
        printf '  %sℹ%s NATS not detected in this namespace (not an EVO namespace?, skip)\n' "$CYN" "$NC"
        return
    fi

    local pods_json pod_names box_pod
    pods_json=$(_k8s_get pods)
    pod_names=$(printf '%s\n' "$pods_json" | jq -r '.items[].metadata.name')
    box_pod=$(printf '%s\n' "$pod_names" | grep -E '^nats-main-box' | head -n1)

    [[ -z "$box_pod" ]] && box_pod=$(printf '%s\n' "$pod_names" | grep -E '^nats-space-box' | head -n1)
    [[ -z "$box_pod" ]] && box_pod=$(printf '%s\n' "$pod_names" | grep -E 'nats-.*-box' | head -n1)

    local _OVERFLOW_DETAILS=""
    local -a _CANNOT_FETCH=()

    if [[ -z "$box_pod" ]]; then
        printf '  %sℹ%s NATS box pod not found, JetStream checks skipped (likely not deployed by design)\n' "$CYN" "$NC"
        return
    fi

    local servers=("nats-main" "nats-space")
    local st_found=0 kv_found=0
    local all_stream_names=""
    local services_json cm_json
    services_json=$(_k8s_get services)
    cm_json=$(_k8s_get configmaps)

    for srv in "${servers[@]}"; do
        if ! printf '%s\n' "$services_json" | jq -e --arg s "$srv" '.items[] | select(.metadata.name == $s)' >/dev/null 2>&1; then
            continue
        fi
        echo "  [$srv]"

        # --- Streams ---
        local streams_out stderr_file stderr_out
        stderr_file=$(mktemp)
        streams_out=$(LC_ALL=C timeout 15s kubectl exec -n "$NS" "$box_pod" -- \
                nats stream ls -s "${srv}:4222" 2>"$stderr_file" \
            | awk -F'│' '/^│/ && $2 !~ /Name/ && $2 !~ /─/ && NF > 6 {
                name=$2; msgs=$5; size=$6;
                gsub(/,/, "", msgs);
                gsub(/^[ \t]+|[ \t]+$/, "", name);
                gsub(/^[ \t]+|[ \t]+$/, "", msgs);
                gsub(/^[ \t]+|[ \t]+$/, "", size);
                if (name != "" && msgs != "") print name "\t" msgs "\t" size;
            }')
        stderr_out=$(head -n 1 "$stderr_file" 2>/dev/null | cut -c1-160)
        rm -f "$stderr_file"
        all_stream_names+="$(printf '%s\n' "$streams_out" | cut -f1)"$'\n'

        if [[ -z "$streams_out" ]]; then
            if [[ -n "$stderr_out" ]]; then
                printf '    %s⚠%s Streams: cannot fetch — %s\n' "$YEL" "$NC" "$stderr_out"
                _CANNOT_FETCH+=("${srv}/streams")
            else
                echo "    Streams: (none)"
            fi
        else
            local nonempty_streams
            nonempty_streams=$(printf '%s\n' "$streams_out" | awk -F'\t' '
                {
                    name=$1; msgs=$2; size=$3; gsub(/,/, "", msgs); mb=0;
                    if (size ~ /GiB|GB/) { split(size, a, " "); mb=a[1]*1024 }
                    else if (size ~ /MiB|MB/) { split(size, a, " "); mb=a[1] }
                    else if (size ~ /KiB|KB/) { split(size, a, " "); mb=a[1]/1024 }
                    if (mb > 0) printf "%.4f\t%s\t%s\t%s\n", mb, name, msgs, size;
                }' | sort -rn)

            local nonempty_count
            nonempty_count=$(printf '%s\n' "$nonempty_streams" | grep -c . || true)

            if (( nonempty_count == 0 )); then
                echo "    Streams: (all empty, 0 B)"
            else
                echo "    Top 5 streams (by size):"
                while IFS=$'\t' read -r mb name msgs size_str; do
                    local size_mb="${mb%.*}"
                    [[ -z "$size_mb" ]] && size_mb=0
                    local status=""
                    if [[ "$msgs" =~ ^[0-9]+$ ]]; then
                        [[ "$msgs" -gt "$NATS_STREAM_MAX_MSGS" ]] && status=" ${YEL}⚠ [many msgs]${NC}"
                    fi
                    [[ "$size_mb" -gt "$NATS_STREAM_MAX_MB" ]] && status=" ${YEL}⚠ [large size]${NC}"

                    # Если стрим большой (> 50% от NATS_STREAM_MAX_MB), проверяем его внутренние лимиты
                    if (( size_mb > (NATS_STREAM_MAX_MB / 2) )); then
                        local stream_info
                        stream_info=$(LC_ALL=C timeout 10s kubectl exec -n "$NS" "$box_pod" -- \
                            nats stream info "$name" -s "${srv}:4222" -j 2>/dev/null || true)
                        if [[ -n "$stream_info" ]]; then
                            local max_bytes max_msgs
                            max_bytes=$(printf '%s\n' "$stream_info" | jq -r '.config.max_bytes // 0')
                            max_msgs=$(printf '%s\n' "$stream_info" | jq -r '.config.max_msgs // 0')
                            local cur_bytes
                            cur_bytes=$(printf '%s\n' "$stream_info" | jq -r '.state.bytes // 0')

                            if (( max_bytes > 0 && cur_bytes >= (max_bytes * NATS_STREAM_FULL_PCT / 100) )); then
                                status="${status} ${YEL}⚠ [stream limit reached: ${NATS_STREAM_FULL_PCT}% of max_bytes]${NC}"
                            fi
                            if (( max_msgs > 0 && msgs >= (max_msgs * NATS_STREAM_FULL_PCT / 100) )); then
                                status="${status} ${YEL}⚠ [stream limit reached: ${NATS_STREAM_FULL_PCT}% of max_msgs]${NC}"
                            fi
                        fi
                    fi

                    local disp_name
                    disp_name=$(_truncate_name "$name" 40)
                    printf '      %-40s msgs=%-10s size=%-10s%s\n' "$disp_name" "$msgs" "$size_str" "$status"
                    if [[ -n "$status" ]]; then
                        st_found=1
                        _OVERFLOW_DETAILS+="${srv}/${name}(${size_str}) "
                    fi
                done < <(printf '%s\n' "$nonempty_streams" | head -n 5)
            fi
        fi

        # --- Пороговая проверка по ВСЕМ стримам ---
        if [[ -n "$streams_out" ]]; then
            local _top5_names _s_name _s_msgs _s_size _s_mb _extra_out=""
            _top5_names=$(printf '%s\n' "${nonempty_streams:-}" | head -n 5 | cut -f2)
            while IFS=$'\t' read -r _s_name _s_msgs _s_size; do
                [[ "$_s_msgs" =~ ^[0-9]+$ ]] || continue
                _s_mb=$(_size_to_mb "$_s_size")
                if (( _s_msgs > NATS_STREAM_MAX_MSGS || _s_mb > NATS_STREAM_MAX_MB )); then
                    st_found=1
                    if ! printf '%s\n' "$_top5_names" | grep -qxF "$_s_name"; then
                        _OVERFLOW_DETAILS+="${srv}/${_s_name}(${_s_size}) "
                        _extra_out+="      $(_truncate_name "$_s_name" 40) msgs=${_s_msgs} size=${_s_size}"$'\n'
                    fi
                fi
            done <<< "$streams_out"
            if [[ -n "$_extra_out" ]]; then
                echo "    ${YEL}⚠ Above thresholds (outside top-5):${NC}"
                printf '%s' "$_extra_out"
            fi
        fi

        # --- Проверка лимитов стримов vs max_file_store (Error 10047) ---
        local mfs_str mfs_bytes=0
        mfs_str=$(printf '%s\n' "$cm_json" \
            | jq -r --arg cm "${srv}-config" '
                .items[]? | select(.metadata.name == $cm) | .data["nats.conf"] // empty
            ' 2>/dev/null \
            | grep -oE '"max_file_store"[[:space:]]*:[[:space:]]*[^,}]+' | head -1 \
            | sed -E 's/.*:[[:space:]]*//; s/^"//; s/"$//' || true)
        
        if [[ -n "$mfs_str" ]]; then
            mfs_bytes=$(_mfs_to_bytes "$mfs_str")
        fi

        if (( mfs_bytes > 0 )) && [[ -n "$streams_out" ]]; then
            local sum_max_bytes=0 sum_size=0
            local report_json
            # Пытаемся получить всё одним запросом (быстро)
            report_json=$(LC_ALL=C timeout 20s kubectl exec -n "$NS" "$box_pod" -- \
                nats stream report -j -s "${srv}:4222" 2>/dev/null || true)

            if printf '%s' "$report_json" | jq -e . >/dev/null 2>&1; then
                sum_max_bytes=$(printf '%s' "$report_json" | jq '[.[] | .config.max_bytes // 0] | add // 0')
                sum_size=$(printf '%s' "$report_json" | jq '[.[] | .state.bytes // 0] | add // 0')
            else
                # Fallback для старых версий nats CLI: не более NATS_FALLBACK_STREAM_LIMIT стримов
                # и с проверкой остатка бюджета — иначе десятки стримов × 10с съедают весь лимит.
                local stream_names _fb_total _fb_done=0
                stream_names=$(printf '%s\n' "$streams_out" | cut -f1 | grep -v '^$')
                _fb_total=$(printf '%s\n' "$stream_names" | grep -c .)
                for s_name in $(printf '%s\n' "$stream_names" | head -n "$NATS_FALLBACK_STREAM_LIMIT"); do
                    _budget_left || break
                    local info_json
                    info_json=$(LC_ALL=C timeout 10s kubectl exec -n "$NS" "$box_pod" -- \
                        nats stream info -j "$s_name" -s "${srv}:4222" 2>/dev/null || true)
                    # Также проверяем на валидность JSON
                    if printf '%s' "$info_json" | jq -e . >/dev/null 2>&1; then
                        local mb sb
                        mb=$(printf '%s' "$info_json" | jq '.config.max_bytes // 0')
                        sb=$(printf '%s' "$info_json" | jq '.state.bytes // 0')
                        sum_max_bytes=$((sum_max_bytes + mb))
                        sum_size=$((sum_size + sb))
                    fi
                    _fb_done=$(( _fb_done + 1 ))
                done
                if (( _fb_done < _fb_total )); then
                    printf '    %sℹ%s Streams limits: посчитано по %d из %d стримов (лимит fallback) — сумма занижена\n' \
                        "$CYN" "$NC" "$_fb_done" "$_fb_total"
                    summary_add 2 "NATS $srv: stream limits summed over ${_fb_done}/${_fb_total} streams (partial)"
                fi
            fi

            local pct=$(( sum_max_bytes * 100 / mfs_bytes ))
            local sum_max_h sum_size_h mfs_h
            sum_max_h=$(_format_size "$sum_max_bytes")
            sum_size_h=$(_format_size "$sum_size")
            mfs_h=$(_format_size "$mfs_bytes")

            printf '    Streams limits: Max Allocated: %-8s Used: %-8s (max_file_store: %-8s) — %s%%\n' \
                "$sum_max_h" "$sum_size_h" "$mfs_h" "$pct"

            if (( sum_max_bytes > mfs_bytes )); then
                err "    Stream max_bytes sum ($sum_max_h) exceeds max_file_store ($mfs_h)!"
                err "    → Creating new streams will fail with Error 10047 (insufficient storage)."
                summary_add 0 "NATS $srv: Stream limits sum > max_file_store (Error 10047 expected)"
            elif (( pct >= 90 )); then
                err "    Stream limits sum is at ${pct}% of max_file_store. Approaching Error 10047."
                summary_add 0 "NATS $srv: Stream limits at ${pct}% of max_file_store (critical: data loss risk)"
            fi
        fi

        # --- KV Buckets ---
        local kv_out kv_stderr_file kv_stderr_out
        kv_stderr_file=$(mktemp)
        kv_out=$(LC_ALL=C timeout 15s kubectl exec -n "$NS" "$box_pod" -- \
                nats kv ls -s "${srv}:4222" 2>"$kv_stderr_file" \
            | awk -F'│' '/^│/ && $2 !~ /Bucket/ && $2 !~ /─/ && NF > 6 {
                name=$2; size=$5; vals=$6;
                gsub(/^[ \t]+|[ \t]+$/, "", name);
                gsub(/^[ \t]+|[ \t]+$/, "", size);
                gsub(/^[ \t]+|[ \t]+$/, "", vals);
                if (name != "" && vals != "") print name "\t" vals "\t" size;
            }')
        kv_stderr_out=$(head -n 1 "$kv_stderr_file" 2>/dev/null | cut -c1-160)
        rm -f "$kv_stderr_file"

        if [[ -z "$kv_out" ]]; then
            if [[ -n "$kv_stderr_out" ]]; then
                printf '    %s⚠%s KV Buckets: cannot fetch — %s\n' "$YEL" "$NC" "$kv_stderr_out"
                _CANNOT_FETCH+=("${srv}/kv")
            else
                echo "    KV Buckets: (none)"
            fi
        else
            local local_kv_found=0
            while IFS=$'\t' read -r name vals size_str; do
                if [[ "$vals" =~ ^[0-9]+$ ]]; then
                    local size_mb
                    size_mb=$(_size_to_mb "$size_str")
                    local status=""
                    [[ "$vals" -gt "$NATS_KV_MAX_VALS" ]] && status="${status} [many values]"
                    [[ "$size_mb" -gt "$NATS_KV_MAX_MB" ]] && status="${status} [large size]"
                    if [[ -n "$status" ]]; then
                        local_kv_found=1; kv_found=1
                        _OVERFLOW_DETAILS+="${srv}/kv:${name}(${size_str}) "
                        printf '    %s⚠ %-45s vals=%-10s size=%-10s%s%s\n' "$YEL" "$name" "$vals" "$size_str" "$status" "$NC"
                    fi
                fi
            done <<< "$kv_out"
            (( local_kv_found == 0 )) && echo "    ${GRN}✔ all KV buckets within thresholds${NC}"
        fi

        # --- Проверка Consumer'ов (застой сообщений) ---
        local consumers_out
        consumers_out=$(LC_ALL=C timeout 15s kubectl exec -n "$NS" "$box_pod" -- nats consumer ls -s "${srv}:4222" 2>/dev/null || true)
        if [[ -n "$consumers_out" ]]; then
            local stuck_consumers
            stuck_consumers=$(echo "$consumers_out" | awk -F'│' '
                /^│/ && $2 !~ /Stream/ && $2 !~ /─/ && NF > 5 {
                    stream = $2; consumer = $3; pending = $4;
                    gsub(/^[ \t]+|[ \t]+$/, "", stream);
                    gsub(/^[ \t]+|[ \t]+$/, "", consumer);
                    gsub(/^[ \t]+|[ \t]+$/, "", pending);
                    if (pending ~ /^[0-9]+$/ && pending > 1000) {
                        printf "%s/%s(%s) ", stream, consumer, pending;
                    }
                }')
            if [[ -n "$stuck_consumers" ]]; then
                warn "Consumers with large pending queues (>1000 msgs): $stuck_consumers"
                summary_add 1 "NATS consumers have large backlog (target apps down?)"
            fi
        fi

        # Проверить, что у критичных стримов есть consumers
        local critical_streams="${NATS_CRITICAL_STREAMS:-r-space-telemetry}"
        local stream_exists=0 _cs
        for _cs in $critical_streams; do
            if printf '%s' "$streams_out" | grep -q "^${_cs}"$'\t'; then
                stream_exists=1; break
            fi
        done
        (( stream_exists == 0 )) && continue
        for stream in $critical_streams; do
            local consumers_count
            consumers_count=$(printf '%s' "$consumers_out" | grep -c "$stream" || true)
            if (( consumers_count == 0 )); then
                err "Stream $stream has no consumers"
                summary_add 0 "Critical stream $stream has no consumers (messages will accumulate)"
            fi
        done

        # Проверить, что NATS_HOST у vector-aggregator указывает на правильный NATS
        local aggregator_nats_host
        aggregator_nats_host=$(kubectl get deploy -n "$NS" r-space.vector-aggregator -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="NATS_HOST")].value}' 2>/dev/null || true)
        if [[ -n "$aggregator_nats_host" ]]; then
            # Найти, на каком NATS находится стрим r-space-telemetry
            local telemetry_stream_location=""
            for _srv in "${servers[@]}"; do
                local stream_info
                stream_info=$(LC_ALL=C timeout 10s kubectl exec -n "$NS" "$box_pod" -- \
                nats stream info r-space-telemetry -s "${_srv}:4222" -j 2>/dev/null || true)
                if [[ -n "$stream_info" ]]; then
                    telemetry_stream_location="$_srv"
                    break
                fi
            done
            if [[ -n "$telemetry_stream_location" && "$aggregator_nats_host" != "$telemetry_stream_location" ]]; then
                err "vector-aggregator NATS_HOST=$aggregator_nats_host, but r-space-telemetry is on $telemetry_stream_location"
                summary_add 0 "vector-aggregator NATS_HOST mismatch (should be $telemetry_stream_location)"
            fi
        fi
    done

    # --- Сверка: стримы, которых ждут поды (по логам), с фактическими в NATS ---
    all_stream_names=$(printf '%s' "$all_stream_names" | grep -v '^$' | sort -u)
    if (( ${#MISSING_NATS_STREAMS[@]} > 0 )); then
        local missing_found=0
        for _s in "${MISSING_NATS_STREAMS[@]}"; do
            [[ -z "$_s" ]] && continue
            if ! printf '%s\n' "$all_stream_names" | grep -qxF "$_s"; then
                printf '  %s✖ stream "%s" — referenced in pod logs, but not present in NATS%s\n' "$RED" "$_s" "$NC"
                missing_found=$(( missing_found + 1 ))
            fi
        done
        if (( missing_found > 0 )); then
            summary_add 0 "$missing_found NATS stream(s) missing (referenced by failing pods)"
        fi
    fi

    if (( ${#_CANNOT_FETCH[@]} > 0 )); then
        local _cf_list
        _cf_list=$(printf '%s, ' "${_CANNOT_FETCH[@]}")
        summary_add 1 "NATS JetStream: cannot fetch ${_cf_list%, } (skip)"
    fi

    if (( st_found == 0 && kv_found == 0 )); then
        ok "no overflows detected in JetStream"
    else
        if [[ -n "$_OVERFLOW_DETAILS" ]]; then
            summary_add 1 "JetStream overflow: ${_OVERFLOW_DETAILS% }"
        else
            summary_add 1 "JetStream overflow detected (streams or KV buckets above thresholds)"
        fi
    fi

    _end_timer
}

# Назначение:
#   Проверяет ConfigMap'ы vector-компонентов на наличие scrape targets,
#   ссылающихся на несуществующие Service.
#   Парсит http://<name>:<port>/metrics из данных ConfigMap и сверяет
#   с фактическим списком Service в namespace.
# Выход:
#   stdout — отчёт о scrape targets;
#   SUMMARY — warning для каждого target с несуществующим Service.
check_vector_scrape_targets() {
    log_section "VECTOR SCRAPE TARGETS"
    local cm_json services_json
    cm_json=$(_k8s_get configmaps)
    services_json=$(_k8s_get services)
  
    local vector_cms
    vector_cms=$(printf '%s' "$cm_json" | jq -r '.items[] | select(.metadata.name | test("vector.*-env|vector.*-config|nats-space-surveyor|nats-main-surveyor")) | .metadata.name')
  
    local found_issues=0
    for cm in $vector_cms; do
        local cm_data
        cm_data=$(printf '%s' "$cm_json" | jq -r --arg cm "$cm" '.items[] | select(.metadata.name == $cm) | .data | to_entries[] | .value')
        local targets
        targets=$(printf '%s' "$cm_data" | grep -oE 'http://[a-zA-Z0-9.-]+:[0-9]+/metrics' || true)
        for target in $targets; do
            local svc_name
            local full_host
            full_host=$(echo "$target" | sed -E 's|http://([a-zA-Z0-9.-]+):[0-9]+/metrics|\1|')
            svc_name="${full_host%%.*}"
            # Пропустить headless Services (имена подов вида <pod-name>.<svc-name>)
            if [[ "$full_host" == *.* && "$full_host" != "$svc_name" ]]; then
                local possible_svc="${full_host#*.}"
                possible_svc="${possible_svc%%.*}"
                # Если вторая часть похожа на Service — пропускаем (это headless)
                if printf '%s' "$services_json" | jq -e --arg s "$possible_svc" '.items[] | select(.metadata.name == $s)' >/dev/null 2>&1; then
                    continue
                fi
            fi

            local svc_exists
            svc_exists=$(printf '%s' "$services_json" | jq -r --arg svc "$svc_name" '.items[] | select(.metadata.name == $svc) | .metadata.name' | head -1)
            if [[ -z "$svc_exists" ]]; then
                err "Scrape target $target references non-existent Service $svc_name (in $cm)"
                summary_add 1 "Vector scrape target $target references non-existent Service $svc_name"
                found_issues=1
            fi
        done
    done
    if (( found_issues == 0 )); then
        ok "all scrape targets reference existing Services"
    fi
}

# Назначение:
#   Проверяет ClickHouse: endpoints, HTTP-интерфейс (порт 8123),
#   нативный TCP-порт (9000).
# Примечание:
#   Автодетект пода: сначала имя из CLICKHOUSE_POD, затем паттерн
#   ^(clickhouse|chi-.*|ch-)(-[a-z0-9-]+)?-0$.
check_clickhouse() {
    _start_timer
    log_section "CLICKHOUSE"

    if (( IS_EVO_NS == 0 )); then
        printf '  %sℹ%s ClickHouse not detected in this namespace (not an EVO namespace?, skip)\n' "$CYN" "$NC"
        return
    fi

    local resolved
    resolved=$(_resolve_pod "$CLICKHOUSE_POD" '^(clickhouse|chi-.*|ch-)(-[a-z0-9-]+)?-0$')
    [[ -z "$resolved" ]] && resolved=$(_resolve_pod "$CLICKHOUSE_POD" '^clickhouse-[a-z0-9]+-[a-z0-9]+$')
    if [[ -z "$resolved" ]]; then
        local ch_svc_exists=0
        local services_json
        services_json=$(_k8s_get services)
        if [[ "$services_json" != "{}" ]] && \
           printf '%s\n' "$services_json" | jq -e '.items[] | select(.metadata.name | test("clickhouse"; "i"))' >/dev/null 2>&1; then
            ch_svc_exists=1
        fi
        if (( ch_svc_exists )); then
            warn "pod $CLICKHOUSE_POD not found, но svc/clickhouse* есть — проверьте деплой"
            summary_add 1 "ClickHouse pod not found"
        else
            printf '  %sℹ%s pod %s not found, no clickhouse svc in ns (skip)\n' "$CYN" "$NC" "$CLICKHOUSE_POD"
        fi
        return
    fi
    if [[ "$resolved" != "$CLICKHOUSE_POD" ]]; then
        printf '  %sⓘ%s auto-detected: %s (CLICKHOUSE_POD was '\''%s'\'')\n' \
            "$CYN" "$NC" "$resolved" "$CLICKHOUSE_POD"
        CLICKHOUSE_POD="$resolved"
    fi

    # --- Endpoints ---
    local endpoints_json ep_pods
    endpoints_json=$(_k8s_get endpoints)
    ep_pods=$(printf '%s\n' "$endpoints_json" | jq -r '
        .items[] |
        select(.metadata.name | test("clickhouse|^ch-")) |
        .subsets[]?.addresses[]?.ip
    ' 2>/dev/null | head -1)
    if [[ -n "$ep_pods" ]]; then
        ok "endpoints svc/clickhouse = $ep_pods (K8s видит под как Ready)"
    else
        warn "не найден сервис с endpoints для ClickHouse"
    fi

    # --- HTTP ping (порт 8123) ---
    local http_result http_ok=0
    if http_result=$(timeout "${EXEC_TIMEOUT}s" kubectl exec -n "$NS" "$CLICKHOUSE_POD" -- \
            wget -qO- "http://127.0.0.1:${CLICKHOUSE_HTTP_PORT}/ping" 2>&1); then
        if [[ "$http_result" == *"Ok."* ]]; then
            ok "HTTP :$CLICKHOUSE_HTTP_PORT /ping = OK"
            http_ok=1
        else
            warn "HTTP :$CLICKHOUSE_HTTP_PORT /ping = неожиданный ответ: $(echo "$http_result" | cut -c1-100)"
        fi
    elif timeout "${EXEC_TIMEOUT}s" kubectl exec -n "$NS" "$CLICKHOUSE_POD" -- \
            curl -sf "http://127.0.0.1:${CLICKHOUSE_HTTP_PORT}/ping" >/dev/null 2>&1; then
        ok "HTTP :$CLICKHOUSE_HTTP_PORT /ping = OK (via curl)"
        http_ok=1
    elif timeout "${EXEC_TIMEOUT}s" kubectl exec -n "$NS" "$CLICKHOUSE_POD" -- \
            /bin/sh -c 'command -v wget || command -v curl || command -v nc' >/dev/null 2>&1; then
        warn "HTTP :$CLICKHOUSE_HTTP_PORT /ping = unreachable (wget/curl есть, но порт закрыт)"
        summary_add 1 "ClickHouse HTTP interface unreachable"
    else
        printf '  %sℹ%s HTTP :%s /ping — skipped (image без wget/curl/nc — distroless)\n' "$CYN" "$NC" "$CLICKHOUSE_HTTP_PORT"
    fi

    # --- Нативный TCP-порт (9000) ---
    if (( http_ok )); then
        local tcp_ok=0
        if timeout "${EXEC_TIMEOUT}s" kubectl exec -n "$NS" "$CLICKHOUSE_POD" -- \
                bash -c "echo > /dev/tcp/127.0.0.1/${CLICKHOUSE_TCP_PORT}" >/dev/null 2>&1; then
            tcp_ok=1
        elif timeout "${EXEC_TIMEOUT}s" kubectl exec -n "$NS" "$CLICKHOUSE_POD" -- \
                nc -z -w 2 127.0.0.1 "${CLICKHOUSE_TCP_PORT}" >/dev/null 2>&1; then
            tcp_ok=1
        fi
        if (( tcp_ok )); then
            ok "TCP :$CLICKHOUSE_TCP_PORT (native) = open"
        elif timeout "${EXEC_TIMEOUT}s" kubectl exec -n "$NS" "$CLICKHOUSE_POD" -- \
                /bin/sh -c 'command -v bash || command -v nc' >/dev/null 2>&1; then
            warn "TCP :$CLICKHOUSE_TCP_PORT (native) — closed (bash/nc есть, но порт не слушает)"
            summary_add 1 "ClickHouse native TCP port unreachable"
        else
            printf '  %sℹ%s TCP :%s (native) — skipped (image без bash/nc — distroless)\n' "$CYN" "$NC" "$CLICKHOUSE_TCP_PORT"
        fi
    fi

    _end_timer
}

# Назначение:
#   Выполняет GET к HTTP API Prometheus изнутри пода.
# Вход:
#   $1 — имя пода Prometheus;
#   $2 — путь запроса (начиная с "/").
# Выход:
#   stdout — тело ответа; пусто при ошибке.
_prom_api() {
        local pod="$1" path="$2"
        timeout "${EXEC_TIMEOUT}s" kubectl exec -n "$NS" "$pod" -c prometheus -- \
                wget -qO- "http://127.0.0.1:${PROMETHEUS_PORT}${path}" 2>/dev/null
}

# Назначение:
#   Выполняет instant-query к Prometheus и возвращает первое скалярное значение.
# Вход:
#   $1 — имя пода Prometheus;
#   $2 — PromQL-выражение.
# Выход:
#   stdout — значение метрики; пусто при ошибке или отсутствии результата.
_prom_metric() {
    local pod="$1" query="$2" r
    r=$(_prom_api "$pod" "/api/v1/query?query=$query") || return
    printf '%s' "$r" | jq -r '.data.result[0].value[1] // empty'
}

# Назначение:
#   Снимает состояние TSDB Prometheus через HTTP API: head_series, blocks,
#   WAL, retention, out-of-order samples; печатает top-5 метрик по cardinality.
check_prometheus() {
    local pods_json resolved="" explicit_miss=0
    pods_json=$(_k8s_get pods)

    # 1) Явно заданный PROMETHEUS_POD
    if [[ -n "$PROMETHEUS_POD" ]]; then
        if printf '%s\n' "$pods_json" | jq -e --arg p "$PROMETHEUS_POD" \
                '.items[] | select(.metadata.name == $p)' >/dev/null 2>&1; then
            resolved="$PROMETHEUS_POD"
        else
            explicit_miss=1
        fi
    fi

    # 2) Автодетект по имени пода (StatefulSet: prometheus-0, prometheus-kube-prometheus-stack-prometheus-0 и т.п.)
    if [[ -z "$resolved" && "$explicit_miss" -eq 0 ]]; then
        resolved=$(printf '%s\n' "$pods_json" | jq -r '
            .items[] | select(.metadata.name | test("^prometheus.*-[0-9]+$")) |
            .metadata.name' | head -1)
    fi

    # 3) Ничего не нашли
    if [[ -z "$resolved" ]]; then
        # Если пользователь явно задал PROMETHEUS_POD, но под не найден — скажем об этом.
        # Иначе (не Prometheus-namespace) — молча пропускаем всю секцию.
        if (( explicit_miss )); then
            log_section "PROMETHEUS TSDB (via API)"
            printf '  %sℹ%s PROMETHEUS_POD=%s not found, skipping\n' "$CYN" "$NC" "$PROMETHEUS_POD"
        fi
        return
    fi

    # 4) Под найден — печатаем заголовок секции и работаем
    log_section "PROMETHEUS TSDB (via API)"
    printf '  %sⓘ%s Prometheus pod: %s\n' "$CYN" "$NC" "$resolved"

    # Готовность контейнера prometheus
    local ready_state
    ready_state=$(printf '%s\n' "$pods_json" | jq -r --arg p "$resolved" '
        .items[] | select(.metadata.name == $p) |
        .status.containerStatuses[]? | select(.name == "prometheus") |
        (if .ready then "ready" else "not-ready" end)' | head -1)
    if [[ "$ready_state" != "ready" ]]; then
        printf '  %s⚠%s pod not Ready (%s) — API snapshot unavailable\n' "$YEL" "$NC" "${ready_state:-unknown}"
        summary_add 1 "Prometheus pod $resolved not Ready (TSDB snapshot skipped)"
        return
    fi

    # TSDB status
    local tsdb; tsdb=$(_prom_api "$resolved" "/api/v1/status/tsdb")
    if ! printf '%s' "$tsdb" | jq -e '.status == "success"' >/dev/null 2>&1; then
        printf '  %s⚠%s /api/v1/status/tsdb unavailable\n' "$YEL" "$NC"
        summary_add 1 "Prometheus TSDB API unreachable"
        return
    fi

    local head_series; head_series=$(printf '%s' "$tsdb" | jq -r '.data.headStats.numSeries // 0')
    kv "head_series" "$head_series"

    local blocks wal
    blocks=$(_prom_metric "$resolved" "prometheus_tsdb_blocks_loaded")
    wal=$(_prom_metric "$resolved" "prometheus_tsdb_wal_segments")
    [[ -n "$blocks" ]] && kv "blocks_loaded" "$blocks"
    [[ -n "$wal"    ]] && kv "wal_segments"  "$wal"

    # Retention
    local flags ret_time ret_size
    flags=$(_prom_api "$resolved" "/api/v1/status/flags")
    ret_time=$(printf '%s' "$flags" | jq -r '.data["storage.tsdb.retention.time"] // "-"')
    ret_size=$(printf '%s' "$flags" | jq -r '.data["storage.tsdb.retention.size"] // "-"')
    kv "retention.time" "$ret_time"
    kv "retention.size" "$ret_size"

    # Hints
    if [[ "$head_series" =~ ^[0-9]+$ ]] && (( head_series > 500000 )); then
        summary_add 1 "Prometheus cardinality: head_series=$head_series (>500k) — consider metric_relabel_configs"

        # Top-5 метрик по числу серий (URL-encoded GET — busybox-wget в образе
        # не отправляет POST form-data корректно, поэтому GET + заранее закодированная строка)
        local _top_q='topk(5%2C%20count%20by%20(__name__)%20(%7B__name__%3D~%22.%2B%22%7D))'
        local top_metrics
        top_metrics=$(_prom_api "$resolved" "/api/v1/query?query=${_top_q}")

        if printf '%s' "$top_metrics" | jq -e '.status == "success"' >/dev/null 2>&1; then
            local _n
            _n=$(printf '%s' "$top_metrics" | jq '.data.result | length')
            if (( _n > 0 )); then
                echo "    Top metrics by series count:"
                printf '%s' "$top_metrics" | jq -r '.data.result[] |
                    "      \(.metric.__name__ // "?")  \(.value[1] | tonumber | floor)"'

                # Специфично для NATS: если виновник — nats_consumer_* — подсказка
                local _nats_hit
                _nats_hit=$(printf '%s' "$top_metrics" | jq -r '[.data.result[] | select(.metric.__name__ | test("^nats_consumer_"))] | length')
                if [[ "$_nats_hit" =~ ^[0-9]+$ ]] && (( _nats_hit > 0 )); then
                    echo "      💡 NATS consumer_* dominates cardinality. Mitigation:"
                    echo "         drop in PodMonitor: metricRelabelings drop 'nats_consumer_.*'"
                    echo "         find stream: count by (stream_name)(nats_consumer_num_pending)"
                fi
            fi
        fi
    fi
    if [[ "$blocks" =~ ^[0-9]+$ ]] && (( blocks > 50 )); then
        warn "blocks_loaded=$blocks (>50) — compaction backlog, TSDB будет расти быстрее"
        summary_add 1 "Prometheus TSDB: blocks_loaded=$blocks (>50), compaction backlog"
    fi
    if [[ "$ret_size" == "-" ]]; then
        warn "retention.size не задан — PVC может переполниться (add spec.retentionSize)"
        summary_add 1 "Prometheus retentionSize not set (PVC fill risk)"
    fi

    # Out-of-order samples — корневая причина WBL-разбухания и TSDB-фрагментации
    local ooo_total
    ooo_total=$(_prom_metric "$resolved" "sum(prometheus_tsdb_head_out_of_order_samples_appended_total)")
    if [[ -n "$ooo_total" && "$ooo_total" =~ ^[0-9.]+$ ]]; then
        local ooo_int=${ooo_total%.*}
        if (( ooo_int > 10000 )); then
            kv "ooo_samples_total" "$ooo_int"
            warn "out-of-order samples: $ooo_int — target шлёт timestamp'ы в прошлом (WBL будет расти)"
            summary_add 1 "Prometheus: $ooo_int out-of-order samples (find: rate(prometheus_tsdb_head_out_of_order_samples_appended_total[5m]))"
        fi
    fi
}

# ================================= MAIN ======================================

# Назначение:
#   Удаляет временную директорию логов при выходе из скрипта.
# Примечание:
#   Регистрируется через `trap _cleanup_tmp EXIT`.
_cleanup_tmp() {
    local child_pids
    child_pids=$(jobs -p 2>/dev/null)
    if [[ -n "$child_pids" ]]; then
        # shellcheck disable=SC2086
        kill -TERM $child_pids 2>/dev/null || true
        sleep 0.1 2>/dev/null || true
        # Добить тех, кто не успел умереть от TERM
        child_pids=$(jobs -p 2>/dev/null)
        if [[ -n "$child_pids" ]]; then
            # shellcheck disable=SC2086
            kill -KILL $child_pids 2>/dev/null || true
        fi
    fi
    if [[ -n "${_TMP_DIR:-}" && -d "${_TMP_DIR:-}" ]]; then
        rm -rf "$_TMP_DIR" 2>/dev/null || true
    fi
    return 0
}

usage() {
    cat <<EOF
Usage: $0 [OPTIONS] [NAMESPACE]

  -n, --namespace NS      namespace to inspect
      --check-db          run PostgreSQL checks
      --check-nats        run NATS checks (ports + JetStream limits)
      --check-ch          run ClickHouse checks
      --check-prometheus  run Prometheus TSDB snapshot (API)
      --check-pvc-fill    check PVC fill via df -h inside pods (slow; for local-path)
      --full              enable all optional checks
      --jobs-full         show all jobs (default: only failures)
      --resources-full    show resources for Succeeded pods too
  -h, --help              show this help
EOF
}

main() {
    # --- Self-wrap with timeout ---
    if [[ -z "${_K8S_DIAG_WRAPPED:-}" && "${SCRIPT_TIMEOUT:-0}" -gt 0 ]]; then
        export _K8S_DIAG_WRAPPED=1
        local _a
        if (( ! _SCRIPT_TIMEOUT_ENV_SET )); then
            for _a in "$@"; do [[ "$_a" == "--full" ]] && { SCRIPT_TIMEOUT=900; break; }; done
        fi
        export SCRIPT_TIMEOUT
        exec timeout -k 30 "$SCRIPT_TIMEOUT" bash "$0" "$@"
    fi

    # --- Parse arguments ---
    local positional=""
    while [[ $# -gt 0 ]]; do
        case "$1" in
            -n|--namespace)
                if (( $# < 2 )) || [[ -z "${2:-}" ]]; then
                    echo "--namespace requires a value" >&2; exit 2
                fi
                NS="$2"; shift 2 ;;
            --check-db)         CHECK_DB=1; shift ;;
            --check-nats)       CHECK_NATS=1; shift ;;
            --check-ch)         CHECK_CH=1; shift ;;
            --check-prometheus) CHECK_PROMETHEUS=1; shift ;;
            --check-pvc-fill)   CHECK_PVC_FILL=1; shift ;;
            --full)             CHECK_DB=1; CHECK_NATS=1; CHECK_CH=1; CHECK_PVC_FILL=1; CHECK_PROMETHEUS=1; shift ;;
            --jobs-full)        JOBS_FULL=1; shift ;;
            --resources-full)   RESOURCES_FULL=1; shift ;;
            -h|--help)          usage; exit 0 ;;
            -*)                 echo "unknown option: $1" >&2; usage >&2; exit 2 ;;
            *)
                if [[ -n "$positional" ]]; then
                    echo "unexpected argument: $1" >&2; exit 2
                fi
                positional="$1"; shift ;;
        esac
    done

    [[ -z "$NS" ]] && NS="$positional"
    [[ -z "$NS" ]] && NS=$(kubectl config view --minify -o jsonpath='{..namespace}' 2>/dev/null)
    [[ -z "$NS" ]] && NS="default"

    # --- Dependencies check ---
    command -v kubectl >/dev/null 2>&1 || { echo "kubectl not found" >&2; exit 1; }
    command -v jq      >/dev/null 2>&1 || { echo "jq not found"      >&2; exit 1; }

    # --- Kubeconfig check ---
    if [[ -z "${KUBECONFIG:-}" && ! -f "${HOME}/.kube/config" ]]; then
        echo "kubeconfig not found: KUBECONFIG is unset and ${HOME}/.kube/config does not exist" >&2
        echo "  hint: export KUBECONFIG=/path/to/config (e.g. /root/.kube/config)" >&2
        echo "        or run as the user that owns the kubeconfig" >&2
        exit 1
    fi

    # --- API check ---
    timeout "${API_TIMEOUT}s" kubectl get ns >/dev/null 2>&1 \
        || { echo "cannot reach API (kubeconfig: ${KUBECONFIG:-$HOME/.kube/config})" >&2; exit 1; }

    # --- Run ---
    local start_ts
    start_ts=$(date +%s)

    print_header
    check_namespace
    check_release_info
    check_context
    check_nodes
    check_pods
    check_jobs
    check_pdb
    check_quota
    check_security
    check_rbac
    check_resources
    check_logs
    check_events
    check_pvcs
    check_orphaned_configs
    check_empty_configs
    check_endpoints
    check_ingress
    check_certs
    check_cross_refs

    if _budget_left; then
        (( CHECK_PROMETHEUS )) && check_prometheus
        (( CHECK_DB ))         && check_postgres
    else
        _skip_for_budget "PROMETHEUS/POSTGRESQL"
    fi
    if (( CHECK_NATS )); then
        check_nats
        if _budget_left; then
            check_nats_leafnodes;
        else
            _skip_for_budget "NATS LEAFNODES"
        fi
        if _budget_left; then
            check_nats_jetstream;
        else
            _skip_for_budget "NATS JETSTREAM"
        fi
        if _budget_left; then
            check_vector_scrape_targets
        else
            _skip_for_budget "VECTOR SCRAPE TARGETS"
        fi
    fi
    if _budget_left; then
        (( CHECK_CH )) && check_clickhouse
    else
        _skip_for_budget "CLICKHOUSE"
    fi

    print_summary
    log_section "DONE"

    local end_ts elapsed
    end_ts=$(date +%s)
    elapsed=$(( end_ts - start_ts ))
    printf '  %sFinished at %s (elapsed %dm%02ds)%s\n' \
        "$GRN" "$(date '+%H:%M:%S')" $(( elapsed / 60 )) $(( elapsed % 60 )) "$NC"
}

main "$@"

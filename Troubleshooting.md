## Troubleshooting

### Скрипт показывает "release info unavailable"
**Причина:** Отсутствует ConfigMap `platform-release-info` или утилита `evoctl` не найдена.
**Решение:** Убедитесь, что инсталлятор EVO создал ConfigMap, или задайте `EVOCTL_BIN` через ENV.

### Скрипт показывает "etcd: only 1/4 node(s) joined (HA broken)"
**Причина:** Скрипт нашёл в DNS имена `etcd01..03`, но они не настроены как ноды etcd.
**Решение:** Это нормальное поведение для Single-Node кластеров. В v1.0 скрипт корректно определяет такие случаи и не выдаёт ложных тревог.

### Скрипт завершается по таймауту (код 124)
**Причина:** Тяжёлые проверки (NATS JetStream, PVC fill) не успели завершиться.
**Решение:** Увеличьте `SCRIPT_TIMEOUT` (например, `SCRIPT_TIMEOUT=900 ./k8s-diag.sh -n prod --full`).

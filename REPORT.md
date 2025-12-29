# Лабораторная: Go сервис потоковой обработки + Redis + Prometheus + Kubernetes HPA

## 1. Цель работы
Разработать сервис на Go для приёма потоковых метрик (CPU, RPS), выполнить онлайн-аналитику:
- rolling average по окну N=50
- детекция аномалий через z-score, порог |z| > 2σ  
Интегрировать Redis как кэш (хранение последнего summary), добавить Prometheus-метрики, развернуть в Kubernetes (Minikube) с HPA (CPU > 70%, min=2, max=5) и провести нагрузочный тест 1000 RPS.

## 2. Архитектура решения
### Компоненты
- **Go HTTP service** (net/http + chi):
  - POST `/ingest` принимает JSON `{cpu, rps, ts}`
  - GET `/analyze` отдаёт текущий summary из памяти
  - GET `/analyze?source=redis` читает summary из Redis
  - GET `/healthz` health check (в т.ч. Redis)
  - GET `/metrics` Prometheus endpoint
- **Aggregator goroutine**:
  - обработчик `/ingest` кладёт события в buffered channel
  - отдельная goroutine читает channel, обновляет ring buffer окна (N=50),
    считает mean/std, z-score и anomaly flag
  - сохраняет summary в Redis с TTL
- **Redis** (Helm chart) — хранит `summary:last` с TTL=60s
- **Prometheus/Grafana** (kube-prometheus-stack) — сбор метрик и дашборды
- **Kubernetes HPA** — масштабирование deployment по CPU utilization > 70%

### Поток данных
1) Load generator (k6) шлёт 1000 POST/s на Ingress `/ingest`.
2) HTTP handler валидирует JSON и кладёт событие в channel.
3) Aggregator обновляет окно, вычисляет rolling avg/std и z-score.
4) Summary обновляется в памяти + пишется в Redis + выставляются Prometheus gauges.

## 3. Развёртывание (Minikube)
### 3.1 Подготовка кластера
- Запуск: `minikube start`
- Включение metrics-server и ingress:
  - `minikube addons enable metrics-server`
  - `minikube addons enable ingress`

### 3.2 Redis
Redis развернут через Helm (bitnami/redis) с паролем из Secret `redis-auth`.
Хранилище (persistence) отключено для скорости (лабораторный режим).

### 3.3 Приложение
Deployment `iot-analytics`:
- replicas=2
- requests/limits: 100m/500m CPU (важно для HPA)
- readiness/liveness: `/healthz`
- Service ClusterIP + Ingress (nip.io)
- ConfigMap для параметров окна и порога
- Secret для Redis password

### 3.4 HPA
HorizontalPodAutoscaler (autoscaling/v2):
- minReplicas=2, maxReplicas=5
- averageUtilization=70 по CPU

## 4. Мониторинг
### 4.1 Метрики приложения (Prometheus)
Экспортируются метрики:
- `ingest_requests_total`
- `ingest_dropped_total`
- `ingest_latency_seconds` (histogram)
- `cpu_rolling_avg`, `cpu_zscore`, `cpu_anomaly`
- `rps_rolling_avg`, `rps_zscore`, `rps_anomaly`

Подключение через ServiceMonitor `iot-analytics` (Prometheus Operator).

### 4.2 Дашборды Grafana (пример панелей)
1) RPS: `rate(ingest_requests_total[30s])`
2) p95 latency: `histogram_quantile(0.95, sum(rate(ingest_latency_seconds_bucket[1m])) by (le))`
3) Dropped: `rate(ingest_dropped_total[1m])`
4) Rolling avg CPU/RPS: `cpu_rolling_avg`, `rps_rolling_avg`
5) Anomaly flags: `cpu_anomaly`, `rps_anomaly`
6) Реплики deployment: `kube_deployment_status_replicas_available{deployment="iot-analytics"}`

## 5. Нагрузочный тест (1000 RPS)
Использован k6 (constant-arrival-rate):
- rate = 1000 req/s
- duration = 2m
- цель: подтвердить стабильный throughput и наблюдать HPA scaling

### 5.1 Результаты (пример таблицы)
| Параметр | Значение |
|---|---|
| Target RPS | 1000 |
| Фактический RPS (k6 iters/s) | ~1000 |
| Ошибки (http_req_failed) | < 1% |
| p95 latency (k6 / Prometheus) | (вставить из скрина) |
| Max replicas (HPA) | (вставить из `kubectl get hpa -w`) |

### 5.2 Наблюдение HPA
Во время теста выполнены команды:
- `kubectl get hpa -n lab-iot -w`
- `kubectl top pods -n lab-iot`
- `kubectl get deploy -n lab-iot -w`

По скриншотам видно увеличение replicas при росте CPU utilization.

## 6. Выводы
1) Реализована потоковая обработка метрик в Go через goroutines + channel.
2) Rolling average и z-score детекция аномалий работают на окне N=50.
3) Redis успешно используется как кэш последнего summary с TTL.
4) Prometheus метрики собираются и визуализируются в Grafana.
5) HPA масштабирует deployment на основе CPU (при корректной работе metrics-server).

## 7. 5 улучшений (что бы сделал в проде)
1) Custom metrics для HPA (RPS/latency) через Prometheus Adapter.
2) Более точная статистика: Welford + sliding window оптимизация без полного пересчёта.
3) Backpressure: отдельная метрика длины очереди, динамическая деградация.
4) Redis Cluster / Sentinel и retry policy + circuit breaker.
5) Tracing (OpenTelemetry) и структурированные логи (JSON) для корреляции.

## 8. Ссылки на официальные доки
- Prometheus Go client (client_golang): https://github.com/prometheus/client_golang
- Prometheus guide (Go app): https://prometheus.io/docs/guides/go-application/
- Redis Go client guide: https://redis.io/docs/latest/develop/clients/go/
- Kubernetes Ingress в Minikube: https://kubernetes.io/docs/tasks/access-application-cluster/ingress-minikube/
- Kubernetes HPA concept: https://kubernetes.io/docs/concepts/workloads/autoscaling/horizontal-pod-autoscale/
- HPA walkthrough: https://kubernetes.io/docs/tasks/run-application/horizontal-pod-autoscale-walkthrough/

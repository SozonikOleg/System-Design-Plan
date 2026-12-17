# System Design Course — Node.js + Nginx

Проект с тремя инстансами Node.js за балансировщиком нагрузки Nginx.

## Быстрый старт (Docker)

```bash
npm run docker:up
```

Балансировщик: [http://localhost:8081](http://localhost:8081)

Dashboard (Chart.js): [http://localhost:8081/dashboard.html](http://localhost:8081/dashboard.html)

Проверка распределения нагрузки:

```bash
for i in $(seq 1 6); do curl -s --http1.0 -H "Connection: close" http://localhost:8081/; echo; done
```


Остановка:

```bash
npm run docker:down
```

## Локальный запуск без Docker

Три инстанса приложения:

```bash
npm run start:app1   # :3001
npm run start:app2   # :3002
npm run start:app3   # :3003
```

Nginx (если установлен через Homebrew):

```bash
nginx -c "$(pwd)/nginx/nginx.local.conf"
# http://localhost:8080
```

## Архитектура

```
Клиент → Nginx (:8081) → app1 / app2 / app3 (:3000)
              least_conn
```

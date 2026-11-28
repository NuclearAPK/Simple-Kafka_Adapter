# Сборка под Astra Linux 1.8

Контейнерная сборка `SimpleKafka1C.so` для Astra Linux 1.8. Так собрана Linux-библиотека
архива `SimpleKafka1C64_1_10_3_astra18.zip` релиза 1.10.3.

## Почему debian:12

В Astra Linux 1.8 glibc 2.36 и gcc 12, то есть ABI Debian 12. Поэтому библиотека
собирается в образе `debian:12`, а проверяется в официальном образе
`registry.astralinux.ru/library/astra/ubi18:1.8.6`. В самом образе Astra нет
компилятора в доступных репозиториях.

Результат требует не новее `GLIBC_2.36`. Он работает на Astra Linux 1.8, Debian 12
и системах с более новой glibc (проверено на Ubuntu 24.04).

Все зависимости (librdkafka 2.16.0, OpenSSL, curl, protobuf, abseil, boost,
avro-cpp, fmt, cyrus-sasl и др.) vcpkg собирает из исходников как статические
библиотеки (триплет `x64-linux-release`), libstdc++ тоже линкуется статически.
Снаружи нужны только `libc`, `libm`, `libgcc_s`.

## Запуск

Нужен Docker с BuildKit (Docker Desktop или docker 23+). Из корня репозитория:

```powershell
pwsh docker/astra18/build.ps1
```

```sh
docker/astra18/build.sh
```

Результат — в `out/astra18`: `SimpleKafka1C-<версия>-linux-x64-astra18.so` и
`*.build-info.txt` (sha256, ldd, требуемые версии glibc). Версия по умолчанию берётся
из `src/SimpleKafka1C.h`.

Первая сборка собирает зависимости с нуля (десятки минут). Бинарный кеш vcpkg
хранится в cache mount BuildKit, повторные сборки быстрые. Если vcpkg падает на
загрузке с `HTTP error 429` (лимит GitHub), запустите сборку ещё раз.

Параметры `build.ps1`: `-Output`, `-Version`, `-VcpkgRef` (коммит vcpkg, по умолчанию
тот, с которым собран релиз 1.10.3), `-AstraImage`, `-Test`. В `build.sh` то же задаётся
переменными окружения `VER`, `VCPKG_REF`, `ASTRA_IMAGE`.

## Проверка

```powershell
pwsh docker/astra18/build.ps1 -Test
```

Собирает тесты `error-result`, `ssl-fail-fast`, `schema-registry-tls` тем же
компилятором и запускает их в образе Astra (`--network host`). Нужны стенд
`docker/kafka-ssl` (порты 9194/9195) и обычный брокер на `127.0.0.1:9092`.
`schema-registry-tls` пропускается: в образе Astra нет `python3` для заглушки реестра.

## Состав

| Файл | Назначение |
|---|---|
| `Dockerfile` | стадии `deps` (vcpkg), `artifact` (библиотека), `tests` (тестовые программы); порт librdkafka 2.16.0 берётся из `vcpkg-overlay/` в корне репозитория |
| `run-tests.sh` | запуск тестов внутри образа Astra |
| `build.ps1`, `build.sh` | обёртки над `docker build` |

Флаги `-include fmt/format.h` и `-luuid` передаются в командной строке cmake: в
`CMakeLists.txt` их пока нет, без них сборка падает (avro-cpp 1.12, `include/com.h`).

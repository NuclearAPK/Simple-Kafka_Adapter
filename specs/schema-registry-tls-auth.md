# Спецификация: HTTPS и авторизация для Schema Registry

Статус: реализовано 2026-11-25 (1.10.3, решение 2026-11-28 вместо 1.11.0), ветка `feature/schema-registry-tls`. Спецификация и план утверждены. Результаты — раздел 8. Выбран вариант А:
параметры `schema.registry.*` через `УстановитьПараметр`.

Решения по открытым вопросам (раздел 5), принятые вместе с утверждением: маскировать в
`ПолучитьПараметры` и существующие пароли; версия 1.10.3 (сначала планировалась 1.11.0); примеры для нескольких реестров.

## 1. Проблема

Методы реестра схем (`ЗарегистрироватьСхему`, `ПолучитьСхемуПоИД`, `ПолучитьПоследнююСхему`,
`ПолучитьВерсииСхемы`, `УдалитьСхему`) ходят в реестр через `httpRequest`
(`src/schema_registry_methods.cpp`). curl получает только адрес, метод, тело, два заголовка и
таймаут 30 с.

| Возможность | Сейчас |
|---|---|
| HTTPS с сертификатом публичного CA | работает: Windows — хранилище Windows (schannel), Linux — `/etc/ssl/certs` (OpenSSL) |
| свой CA (корпоративный, YandexInternalCA) | нет; только установка CA в систему на каждом сервере |
| клиентский сертификат (mTLS) | нет |
| HTTP Basic (`логин:пароль`, у Yandex Metadata Hub — `api-key:<секрет>`) | нет |
| Bearer-токен | нет |
| отключение проверки имени хоста / отзыва сертификата | нет |
| таймаут запроса | зашит, 30 с |

Подключиться, например, к Yandex Metadata Hub Schema Registry (Basic `api-key:<секрет>`,
доверие к Yandex CA) нельзя.

### Различия платформ

curl собран с разными TLS-бэкендами: Windows — schannel (curl 8.22, фичи `ssl`, `sspi`),
Linux — статический OpenSSL. Из-за этого:

1. Клиентский сертификат в schannel — только PKCS#12 (`.p12`/`.pfx`) или хранилище Windows;
   OpenSSL принимает PEM и PKCS#12. Общий формат — PKCS#12.
2. schannel по умолчанию проверяет отзыв сертификата сервера; для внутреннего CA без
   доступного CRL/OCSP запрос падает с `CRYPT_E_NO_REVOCATION_CHECK`.
3. Статический OpenSSL ищет системные CA в `OPENSSLDIR` = `/etc/ssl`; на RHEL CA лежат в
   `/etc/pki/tls/certs` и могут не найтись (вывод из сборки, на RHEL не проверено).

### Связанный дефект

`ПолучитьПараметры` возвращает значения всех параметров как есть, включая `sasl.password` и
`ssl.key.password`. Новые секреты реестра так отдавать нельзя.

## 2. Требования

### 2.1. Параметры

R1. Параметры с префиксом `schema.registry.` задаются через `УстановитьПараметр`, хранятся вместе
    с остальными и **не передаются в librdkafka** (как `ssl.providers` на Windows), иначе
    `Conf::set` вернёт ошибку неизвестного свойства.

R2. Набор параметров:

| Параметр | Значение | Действие |
|---|---|---|
| `schema.registry.basic.auth.user.info` | `логин:пароль` | HTTP Basic (`CURLOPT_USERNAME`/`PASSWORD`, `CURLAUTH_BASIC`); пароль может содержать `:` — делится по первому `:` |
| `schema.registry.bearer.auth.token` | токен | `Authorization: Bearer <токен>` |
| `schema.registry.ssl.ca.location` | путь к PEM (один или несколько сертификатов) | доверенные CA вместо системных |
| `schema.registry.ssl.ca.pem` | текст PEM | то же, без файла; взаимоисключающий с `ssl.ca.location` |
| `schema.registry.ssl.keystore.location` | путь к PKCS#12 | клиентский сертификат и ключ; Windows и Linux |
| `schema.registry.ssl.keystore.password` | пароль PKCS#12 | |
| `schema.registry.ssl.certificate.location` | путь к PEM | клиентский сертификат; только Linux |
| `schema.registry.ssl.key.location` | путь к PEM | ключ клиента; только Linux |
| `schema.registry.ssl.key.password` | пароль ключа | только Linux |
| `schema.registry.ssl.endpoint.identification.algorithm` | `https` (по умолч.) / `none` | `none` — не проверять имя хоста (`CURLOPT_SSL_VERIFYHOST=0`) |
| `schema.registry.enable.ssl.certificate.verification` | `true` (по умолч.) / `false` | `false` — не проверять сертификат сервера (`CURLOPT_SSL_VERIFYPEER=0`) |
| `schema.registry.ssl.revocation.check` | `full` (по умолч.) / `best_effort` / `none` | только schannel: `CURLSSLOPT_REVOKE_BEST_EFFORT` / `CURLSSLOPT_NO_REVOKE`; на Linux игнорируется |
| `schema.registry.request.timeout.ms` | целое > 0, по умолч. 30000 | `CURLOPT_TIMEOUT_MS` |
| `schema.registry.connect.timeout.ms` | целое > 0, по умолч. 10000 | `CURLOPT_CONNECTTIMEOUT_MS` |

    Имена — как у клиентов Confluent (`basic.auth.user.info`, `bearer.auth.token`,
    `ssl.truststore`/`keystore`) с поправкой на PEM/PKCS#12.

R3. Взаимоисключения и проверки (ошибка до сетевого запроса, метод возвращает значение ошибки
    своего типа, текст в `ПолучитьСообщениеОбОшибке`):
    - заданы и `basic.auth.user.info`, и `bearer.auth.token`;
    - заданы и `ssl.ca.location`, и `ssl.ca.pem`;
    - заданы и `ssl.keystore.location`, и `ssl.certificate.location`;
    - на Windows задан `ssl.certificate.location` / `ssl.key.location` — текст: «schannel принимает
      клиентский сертификат только в PKCS#12: используйте schema.registry.ssl.keystore.location»;
    - `basic.auth.user.info` без `:`;
    - файл из `*.location` не существует или не читается;
    - нечисловой или неположительный таймаут, неизвестное значение перечислимых параметров;
    - Basic или Bearer с адресом `http://` — не ошибка, но (R8) предупреждение в лог.

R4. Без параметров `schema.registry.*` поведение не меняется: системное доверие, без
    авторизации, таймаут 30 с (кроме R6 и нового таймаута подключения 10 с).

### 2.2. TLS по платформам

R5. `ssl.ca.location` / `ssl.ca.pem` — `CURLOPT_CAINFO` / `CURLOPT_CAINFO_BLOB`; поддерживаются
    и schannel, и OpenSSL. Сверить с документацией curl 8.22 для schannel.

R6. Linux, если `ssl.ca.*` не задан: перебрать стандартные пути и взять первый существующий —
    `/etc/ssl/certs/ca-certificates.crt`, `/etc/pki/tls/certs/ca-bundle.crt`,
    `/etc/ssl/ca-bundle.pem`, `/etc/pki/tls/cacert.pem`, `/etc/ssl/cert.pem` (тот же подход, что
    `probe` у librdkafka). Ничего не найдено — оставить поведение curl по умолчанию.

R7. Клиентский сертификат: PKCS#12 — `CURLOPT_SSLCERT` + `CURLOPT_SSLCERTTYPE="P12"` +
    `CURLOPT_KEYPASSWD` на обеих платформах; PEM — `CURLOPT_SSLCERT`/`SSLKEY`/`KEYPASSWD`,
    только Linux.

### 2.3. Безопасность

R8. Секреты (`basic.auth.user.info` целиком, `bearer.auth.token`, `*.password`) не попадают в
    лог, в `ПолучитьСообщениеОбОшибке`, в отладочный вывод curl.

R9. `ПолучитьПараметры` возвращает для секретов `"***"` вместо значения. Секретами считаются
    `schema.registry.basic.auth.user.info`, `schema.registry.bearer.auth.token`, все ключи,
    оканчивающиеся на `.password`, и `sasl.oauthbearer.client.secret`. **Это меняет поведение для
    существующих `sasl.password` и `ssl.key.password`** — см. вопрос 1 в разделе 5.

R10. Ошибки TLS дают подсказку (как в 1.10.3), учитывающую новые параметры: при
     `certificate verify failed` / `SEC_E_UNTRUSTED_ROOT` — предложить
     `schema.registry.ssl.ca.location`; при несовпадении имени — перевыпуск с SAN или
     `schema.registry.ssl.endpoint.identification.algorithm=none`; при
     `CRYPT_E_NO_REVOCATION_CHECK` — `schema.registry.ssl.revocation.check=best_effort`.
     HTTP 401/403 — подсказка проверить `basic.auth.user.info` / `bearer.auth.token`.

### 2.4. Совместимость

R11. Сигнатуры методов не меняются. Новых зависимостей нет. TLS-бэкенд curl не меняется.

## 3. Вне области

- Перевод curl на Windows на OpenSSL (вариант В).
- Автоматическое получение и обновление IAM-токена Yandex (12 ч). Токен передаётся готовым через
  `schema.registry.bearer.auth.token`; обновлять — из 1С.
- Клиентский сертификат из хранилища Windows (`CurrentUser\MY\<отпечаток>`).
- Прокси: curl по-прежнему учитывает переменные окружения `https_proxy`/`no_proxy`.
- Сериализация в формате Confluent (magic byte + id схемы) при отправке.

## 4. Критерии приёмки

Стенд: заглушка реестра `tests/schema-registry-stub` (Python, stdlib `http.server` + `ssl`),
отвечает на `GET /subjects/<s>/versions/latest`, `GET /schemas/ids/<id>`,
`GET /subjects/<s>/versions`, `POST /subjects/<s>/versions`, `DELETE /subjects/<s>`. Режимы:
HTTP; HTTPS с CA стенда; HTTPS + Basic; HTTPS + Bearer; HTTPS + mTLS; сертификат без SAN.
Сертификаты — из `docker/kafka-ssl/gen-certs.sh` (дополнить PKCS#12 клиента). Каждый AC
проверяется на Windows (`.dll`) и на Ubuntu 24 (`.so`, WSL), если не сказано иное.

AC-1. Given реестр по HTTP без авторизации, параметров `schema.registry.*` нет,
      When `ПолучитьПоследнююСхему`, Then схема возвращается, как в 1.10.3.

AC-2. Given HTTPS с CA стенда, When без параметров,
      Then ошибка с подсказкой про `schema.registry.ssl.ca.location`, без падения.

AC-3. Given HTTPS с CA стенда, When `schema.registry.ssl.ca.location` = CA стенда,
      Then схема возвращается. То же с `schema.registry.ssl.ca.pem`.

AC-4. Given HTTPS + Basic, When `schema.registry.basic.auth.user.info` = `api-key:se:cret`,
      Then заглушка видит логин `api-key` и пароль `se:cret`, схема возвращается;
      When пароль неверный, Then ошибка «HTTP error 401» с подсказкой, пароль в тексте не встречается.

AC-5. Given HTTPS + Bearer, When `schema.registry.bearer.auth.token` задан, Then схема возвращается.

AC-6. Given HTTPS + mTLS, When `schema.registry.ssl.keystore.location` + `.password`,
      Then схема возвращается; When клиентский сертификат не задан, Then ошибка TLS.

AC-7. Given HTTPS + mTLS, When `schema.registry.ssl.certificate.location` + `ssl.key.location`,
      Then на Linux схема возвращается, на Windows — ошибка до запроса с советом про PKCS#12.

AC-8. Given сертификат без SAN, When `schema.registry.ssl.endpoint.identification.algorithm=none`
      и CA стенда, Then схема возвращается; без параметра — ошибка с подсказкой про имя хоста.

AC-9. Given заданы и Basic, и Bearer (и другие пары из R3), When любой метод реестра,
      Then ошибка до запроса, заглушка запросов не получила.

AC-10. Given `schema.registry.request.timeout.ms=1000` и заглушка, отвечающая через 3 с,
       When запрос, Then ошибка таймаута не позже чем через 1,5 с.

AC-11. Given `schema.registry.*` заданы, When `ИнициализироватьПродюсера` / `ИнициализироватьКонсьюмера`
       / `ПолучитьСписокТопиков` с рабочим брокером, Then успех (параметры не ушли в librdkafka).

AC-12. Given `schema.registry.basic.auth.user.info`, `sasl.password`, `ssl.key.password` заданы,
       When `ПолучитьПараметры`, Then у них `"***"`, остальные значения без изменений.

AC-13. Windows: Given внутренний CA без доступного CRL, When `schema.registry.ssl.revocation.check=best_effort`,
       Then схема возвращается. (Проверка вручную, если стенд с недоступным CRL не воспроизводится.)

AC-14. Given полный прогон `tests/native-harness`, `tests/error-result`, `tests/ssl-fail-fast`,
       Then все проходят.

## 5. Открытые вопросы

1. **Маскировать ли в `ПолучитьПараметры` существующие `sasl.password` и `ssl.key.password`?**
   Предлагаю да: возврат пароля в открытом виде — утечка, а штатного сценария, где 1С читает
   пароль обратно, не видно. Но это несовместимое изменение. Альтернатива — маскировать только
   новые параметры реестра.
2. **Версия.** Новая функциональность — предлагаю 1.11.0.
3. **Yandex Metadata Hub.** На странице быстрого старта сказано, что Schema Registry
   прекращает работу. Решение универсальное (Confluent-совместимый API), от этого не зависит,
   но пример в документации стоит дать и для Confluent / Karapace / Apicurio.

## 6. Документация

- `docs/schema_registry.md`: раздел «Подключение по HTTPS и авторизация» — таблица параметров,
  различия Windows/Linux, примеры на 1С: Yandex (Basic + CA), Bearer, mTLS через PKCS#12,
  конвертация PEM → PKCS#12 (`openssl pkcs12 -export`).
- `docs/problems.md`: ошибки `SEC_E_UNTRUSTED_ROOT`, `CRYPT_E_NO_REVOCATION_CHECK`, 401.
- `CHANGELOG.md`, `README.md` (если раздел реестра там описан).

## 7. План реализации

### 7.1. Что проверено в коде и заголовках

- Оба `applyKafkaSettings` (C++ и C API) берут параметры из `prepareFilteredSettings`
  (`src/SimpleKafka1C.cpp:947`) — фильтр `schema.registry.*` нужен в одном месте.
- curl 8.22 (`include/curl/curl.h` из vcpkg): есть `CURLOPT_CAINFO_BLOB`, `CURLOPT_SSLCERT_BLOB`,
  `CURLAUTH_BEARER` + `CURLOPT_XOAUTH2_BEARER`, `CURLSSLOPT_NO_REVOKE`,
  `CURLSSLOPT_REVOKE_BEST_EFFORT`. Поддержку каждой опции в schannel сверить с документацией curl
  перед шагом 3 (Context7 / curl.se).
- `ПолучитьПараметры` (`src/SimpleKafka1C.cpp:729`) сериализует `settings` как есть.

### 7.2. Архитектура

Новый модуль `src/schema_registry_config.h/.cpp` без зависимостей от `SimpleKafka1C` (по образцу
`connect_failure`), чтобы покрыть его юнит-тестом:

```cpp
struct RegistryConfig {
    std::string basicUser, basicPassword, bearerToken;
    std::string caLocation, caPem;
    std::string keystoreLocation, keystorePassword;      // PKCS#12
    std::string certLocation, keyLocation, keyPassword;  // PEM, Linux
    bool verifyHost = true, verifyPeer = true;
    enum class Revocation { Full, BestEffort, None } revocation = Revocation::Full;
    long requestTimeoutMs = 30000, connectTimeoutMs = 10000;
};
// R2/R3: разбор и проверки; false + текст ошибки (без секретов)
bool parseRegistryConfig(const std::function<std::string(std::string_view)>& get,
                         RegistryConfig& out, std::string& error);
bool isRegistryKey(std::string_view key);          // R1: префикс "schema.registry."
bool isSecretKey(std::string_view key);            // R9
std::string defaultLinuxCaBundle();                // R6: первый существующий путь или ""
std::string registryHint(const std::string& error, long httpCode);  // R10
```

`httpRequest` (`src/schema_registry_methods.cpp`) вызывает `parseRegistryConfig` и
применяет конфигурацию к `curlHandle` после `curl_easy_reset`. Переиспользуется
`connect_failure::ensureUtf8` и `connectHint` (HTTP-ветка).

### 7.3. Шаги

Каждый шаг: сборка Windows, юнит-тест, затем следующий шаг.

1. **Модуль `schema_registry_config` и юнит-тест `tests/schema-registry-config`.**
   Разбор всех параметров R2, все ошибки R3 (без файлов — через подменённую функцию проверки
   существования), `isSecretKey`, `registryHint`, деление `логин:пароль` по первому `:`.
2. **Фильтр и маскирование.** `prepareFilteredSettings` пропускает `isRegistryKey`;
   `getParameters` подменяет значение на `"***"` при `isSecretKey` (R1, R9). → AC-11, AC-12.
3. **Применение в `httpRequest`.** Таймауты, Basic/Bearer, CA (файл / PEM-blob / Linux-probe),
   PKCS#12 и PEM-сертификат, `VERIFYHOST`/`VERIFYPEER`, `CURLOPT_SSL_OPTIONS` для отзыва под
   `_WIN32`. Ошибка разбора — до `curl_easy_perform`. Секреты не попадают в `msg_err`;
   `CURLOPT_VERBOSE` не включается. После запроса обнулить пароли в `curlHandle`
   (`curl_easy_reset` уже есть в начале следующего запроса — дополнительно сбросить
   `CURLOPT_USERNAME/PASSWORD/XOAUTH2_BEARER/KEYPASSWD` в конце).
4. **Подсказки R10** для TLS и HTTP 401/403; расширить `connectHint` HTTP-ветку упоминанием
   `schema.registry.ssl.ca.location` и `...endpoint.identification.algorithm`.
5. **Заглушка реестра `tests/schema-registry-stub/stub.py`** (stdlib): режимы `--http`,
   `--tls`, `--basic user:pass`, `--bearer token`, `--mtls`, `--delay-ms`; журнал запросов
   в stdout (логин, наличие токена — без значений). `gen-certs.sh` в `docker/kafka-ssl`
   дополнить: серверный сертификат с SAN `127.0.0.1`/`localhost`, `client.p12` с паролем.
6. **Приёмочный тест `tests/schema-registry-tls`** (по образцу `tests/ssl-fail-fast`):
   сам запускает заглушку в нужном режиме (Python: `py`/`python` на Windows, `python3` на
   Linux), вызывает методы компоненты, проверяет AC-1…AC-12. AC-13 — вручную на Windows.
7. **Прогон на Ubuntu 24** (WSL, `.so` из `build-ubuntu.sh`) — те же тесты; AC-14 — полный
   прогон существующих тестов на обеих платформах.
8. **Документация и версия.** `docs/schema_registry.md` (параметры, Windows/Linux, примеры
   Yandex Metadata Hub, Confluent Cloud, Karapace, Apicurio; `openssl pkcs12 -export`),
   `docs/problems.md`, `CHANGELOG.md` 1.10.3 (в т.ч. несовместимое: маскирование паролей в
   `ПолучитьПараметры`), `Version[]` = 1.10.3.

### 7.4. Риски

- schannel и `CURLOPT_CAINFO`: при заданном CA schannel может перестать доверять системному
  хранилищу — это ожидаемо (CA из параметра заменяет системные), описать в документации.
- PKCS#12 со schannel требует, чтобы файл содержал и сертификат, и ключ; ошибки schannel по
  PFX малоинформативны — проверить текст и добавить подсказку.
- Python может отсутствовать на машине разработчика — тест сообщает об этом и пропускает
  сетевые сценарии, юнит-тест остаётся.
- Маскирование паролей в `ПолучитьПараметры` — несовместимое изменение, отражается в CHANGELOG
  отдельным пунктом «Изменено».

## 8. Результаты проверки (2026-11-25)

| Проверка | Windows (`.dll`) | Ubuntu 24 (`.so`, WSL) |
|---|---|---|
| `tests/schema-registry-config` (юнит) | 52/52 | 52/52 |
| `tests/schema-registry-tls` AC-1…AC-12 | 32/33 — не проходит AC-6 | 33/33 |
| AC-13 (`revocation.check=best_effort`) | проверен в AC-3…AC-8: тестовый CA без CRL | неприменимо |
| `tests/connect-failure` | 33/33 | — |
| `tests/error-result` | 12/12 | 12/12 |
| `tests/ssl-fail-fast` | 58/58 | 58/58 |
| `tests/native-harness` | 392/392 (в одном из двух прогонов — 1 нестабильный провал) | не запускался |

### AC-6 на Windows: mTLS с PKCS#12 не работает

curl/schannel не проходит взаимную аутентификацию с ключом из файла `.p12`:
`SEC_E_INTERNAL_ERROR` при TLS 1.3, `SEC_E_ALGORITHM_MISMATCH` при TLS 1.2. Проверено:

- системный `curl.exe` 8.23 (schannel) с тем же `.p12` — та же ошибка;
- сервер `openssl s_server -Verify 1` вместо Python-заглушки — та же ошибка;
- `.p12` в форматах AES-256 (OpenSSL 3 по умолчанию) и 3DES/SHA1 — без разницы;
- `.p12` с атрибутом CSP «Microsoft Enhanced RSA and AES Cryptographic Provider» — без разницы;
  с «Microsoft Software Key Storage Provider» — `SEC_E_UNKNOWN_CREDENTIALS`.

Вывод: ограничение curl/schannel при загрузке ключа из PFX-файла, не дефект компоненты.
Решение (2026-11-25, с согласия пользователя): `client.p12` импортирован в `CurrentUser\MY`,
ссылка `CurrentUser\MY\<отпечаток>` в `schema.registry.ssl.keystore.location` проходит mTLS
(компонента и `curl.exe`, TLS 1.3 и 1.2). Сертификат после проверки удалён. На Windows такая
ссылка не проверяется как файл (`isWindowsStoreReference`). В `schema-registry-tls` проверка
включается переменной `SR_TEST_STORE_THUMBPRINT`; без неё AC-6 с файлом `.p12` по-прежнему
падает на Windows (ожидаемо). Документация указывает хранилище как способ для Windows.

### Отклонения от плана

- Подсказки дополнены текстами schannel `CertFindExtension() returned no extension` и OpenSSL
  `does not match target hostname` (слитно) — найдены на тестах.
- Тексты ответа реестра при HTTP ≥ 400 проходят `connect_failure::ensureUtf8`.
- Заглушка получила режим `--tls12` (для диагностики AC-6).
- Окружение: WSL в режиме сети `mirrored`; Python 3.13 на Windows и в WSL.

# Simple Kafka Connector 1C

[![OpenYellow](https://img.shields.io/endpoint?url=https://openyellow.org/data/badges/2/609486812.json)](https://openyellow.org/grid?data=top&repo=609486812) [![Ask DeepWiki](https://img.shields.io/badge/Ask-DeepWiki-blue)](https://deepwiki.com/NuclearAPK/Simple-Kafka_Adapter)

Внешняя компонента, адаптер к 1С, позволяющий писать, а так же получать сообщения из топиков Apache Kafka. 

Компонента использует библиотеку [Librdkafka](https://github.com/confluentinc/librdkafka).

Полная поддержка [**Exactly-Once**](./docs/transactions.md) семантики. [Примеры использования](./docs/examples/transactions_examples.md).

Реализована поддержка AVRO и Protocol Buffers (Protobuf) для чтения и записи бинарных форматов данных.

Интеграция с Confluent Schema Registry для централизованного управления схемами данных.

[Фоновое чтение (push-режим)](./docs/consumer.md#фоновое-чтение-push-режим): компонента читает сообщения в фоновом потоке и передаёт их пакетами во внешнее событие 1С, без опроса брокера из кода. [Пример формы](./docs/examples/push_consumer.md).

Экспериментальная поддержка работы с очередями (share groups)

## Использование

Версия компоненты 1.1.0 и выше, имеет значительные, не совместимые изменения от более ранних версий. Документация по использованию ранних версий находится [здесь](./docs/OldReleases.md).

Так же доступна книга - ["Apache Kafka и 1С. Первые шаги"](https://github.com/NuclearAPK/Simple-Kafka-Start-Book). В ней описаны самые базовые шаги, которые познакомят вас с брокером Kafka и его интеграции с 1С. 

[Сборка](./docs/building.md) | [Сборка через Visual Studio](./docs/visual_studio_build.md) | [Статическая линковка Protobuf](./docs/protobuf_static_linking.md)

[Подключение внешней компоненты](./docs/connection.md)

[Публикация сообщений](./docs/producer.md)

[Чтение сообщений](./docs/consumer.md)

[Фоновое чтение (push-режим) с доставкой сообщений внешними событиями](./docs/consumer.md#фоновое-чтение-push-режим)

[Очереди (share groups, KIP-932) — экспериментально](./docs/queues.md)

[Транзакции (Exactly-Once семантика)](./docs/transactions.md)

[Админ API](./docs/admin.md)

[ACL (Access Control List)](./docs/acl.md)

[Логирование](./docs/logging.md)

[Статистика](./docs/statistic.md)

[Формирование сообщений в формате AVRO](./docs/avro.md)

[Формирование сообщений в формате Protocol Buffers (Protobuf)](./docs/protobuf.md)

[Schema Registry API](./docs/schema_registry.md)

[Обработка исключений](./docs/exceptionHandling.md)

[Ошибки подключения: SSL, аутентификация, быстрый отказ](./docs/connection-errors.md)

## Готовые сборки

[Опубликованные версии](https://github.com/NuclearAPK/Simple-Kafka_Adapter/releases) доступны в разделе Releases.
Для Windows x86 и x64, Linux x64 и macOS (Intel и Apple Silicon) можно [получить единый ZIP из GitHub Actions](./docs/building.md).

## Известные проблемы и пути их решения

Большинство кейсов, которые связаны с работой компоненты, решаются либо установкой нужных параметров либо периодическим перезапуском компоненты, если она работает продолжительное время.

[Разбор кейсов](./docs/problems.md)

## Скилл для ИИ-агентов

Для разработки на 1С с помощью ИИ-агентов есть скилл
[simple-kafka-1c-skill](https://github.com/NuclearAPK/simple-kafka-1c-skill). Он содержит
правила работы с компонентой, индекс методов и документацию, поэтому модель не выдумывает
методы и не нарушает типовые требования (изолированное подключение, проверка результата,
передача меток времени Строкой).

Скилл в стандартном формате Agent Skills (папка с `SKILL.md`) и работает не только в
[Claude Code](https://claude.com/claude-code), но и в [Codex](https://developers.openai.com/codex/skills),
[OpenCode](https://opencode.ai/docs/skills) и DeepSeek Harness (DSH).

Установка в Claude Code:

```text
/plugin marketplace add NuclearAPK/simple-kafka-1c-skill
/plugin install simple-kafka-1c@simple-kafka-1c
```

В Claude Code, Codex, OpenCode и DSH — скриптом из репозитория скилла:

```powershell
./scripts/install.ps1 -Target all     # или claude,codex,opencode,dsh
```

```sh
scripts/install.sh all                # или claude | codex | opencode | dsh
```

Подробнее, в том числе установка в отдельный проект, — в
[README скилла](https://github.com/NuclearAPK/simple-kafka-1c-skill#установка).

## Список изменений

[Актуальный перечень изменений](./CHANGELOG.md)

## Отказ от ответственности

Внешняя компонента Simple Kafka — это бесплатный инструмент, созданный и поддерживаемый сообществом открытого исходного кода. Инструмент не содержит каких-либо платных функций или планов подписки, которые будут добавлены в будущем.

## Поддерживаемые платформы

✔ Windows 64

✔ Linux 64 (платформа 8.3.24 и выше)

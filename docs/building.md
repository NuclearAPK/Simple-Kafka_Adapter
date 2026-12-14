# Сборка внешней компоненты с использованием vcpkg
- Поставить https://github.com/microsoft/vcpkg по инструкции:
 ```
git clone https://github.com/microsoft/vcpkg
bootstrap-vcpkg
vcpkg integrate install
 ```

- Ставим пакеты Windows:
 ```
vcpkg install librdkafka --triplet x64-windows-static
vcpkg install avro-cpp --triplet x64-windows-static
vcpkg install protobuf --triplet x64-windows-static
vcpkg install abseil --triplet x64-windows-static
vcpkg install utf8-range --triplet x64-windows-static
vcpkg install boost-property-tree --triplet x64-windows-static
vcpkg install boost-json --triplet x64-windows-static
vcpkg install snappy --triplet x64-windows-static
 ```

## Версия avro-cpp

Нужна avro-cpp **1.12.1 или новее**. На более старых версиях (воспроизведено на 1.11.3)
декодирование глубоко вложенной рекурсивной схемы падает: segfault либо
`vector::_M_range_check`, в 1С — `Error decoding AVRO: vector::_M_range_check`. Поэтому
`CMakeLists.txt` останавливает конфигурацию, если найдена версия ниже 1.12.1, и печатает
найденную версию (`-- avro-cpp: 1.12.2`). Если у avro-cpp нет файла версии
(`avro-cpp-config-version.cmake`, например при ручной сборке), выводится предупреждение.

## librdkafka 2.16.0 через overlay-порт

Компонента собирается с librdkafka **2.16.0**. Пока в vcpkg порт отстаёт (2.15.1), версия
задаётся overlay-портом из каталога `vcpkg-overlay/librdkafka` этого репозитория. Команды
выполнять из корня vcpkg: если запустить их из каталога порта, vcpkg примет его `vcpkg.json`
за манифест.

Новая установка:
 ```
vcpkg install "librdkafka[curl,ssl,zlib,zstd]:x64-windows-static" --overlay-ports=<путь к репозиторию>\vcpkg-overlay
 ```

Если librdkafka уже установлена из стандартного порта — обновление (без `--no-dry-run`
команда только показывает план; в нём должна быть одна librdkafka):
 ```
vcpkg upgrade librdkafka:x64-windows-static --overlay-ports=<путь к репозиторию>\vcpkg-overlay
vcpkg upgrade librdkafka:x64-windows-static --overlay-ports=<путь к репозиторию>\vcpkg-overlay --no-dry-run
 ```

Когда порт vcpkg догонит 2.16.0, overlay-порт можно удалить.

Если после обновления пакетов vcpkg сборка падает с `missing and no known rule to make it`
по пути к библиотеке (например, zlib 1.3.2 переименовал `zlib.lib` в `zs.lib`), в кеше CMake
остался старый путь. Сбросить его: `cmake -U "ZLIB_*" out/build/x64-Release`.

В файле CMakeLists.txt в 4-й строке указать путь до библиотек VCPKG, должен оканчиваться на /vcpkg/installed/x64-windows-static.
Сборку можно выполнить в Visual Studio как CMake проект.

# macOS

[SimpleKafka1C macOS](../.github/workflows/macos.yml) собирает одну библиотеку
для Intel (`x86_64`) и Apple Silicon (`arm64`) под macOS 15 и новее.

1. В репозитории откройте **Actions → SimpleKafka1C macOS → Run workflow**.
   Выберите ветку или тег и запустите сборку. Кнопка доступна после добавления
   workflow в основную ветку. Сборка также запускается при отправке тегов `v*`
   и при изменении workflow или скрипта упаковки в любой ветке.
2. Дождитесь завершения задания **universal**. В разделе **Artifacts** скачайте
   **SimpleKafka1C-macOS-universal**. Корень ZIP содержит `MANIFEST.XML` и одну
   версионированную `.dylib`. Для [подключения в 1С](connection.md) используйте
   ZIP целиком. Артефакты `macos-arm64` и `macos-x86_64` нужны только для сборки.

На каждом Mac workflow собирает статические зависимости через vcpkg, проверяет
системные зависимости через `otool -L` и запускает [тест Native API](../tests/error-result)
без брокера. Затем [скрипт упаковки](../.github/scripts/package-macos.sh) объединяет
библиотеки через `lipo`, подписывает результат локальной подписью ad hoc и проверяет
обе архитектуры. На Apple Silicon тест повторяется с готовой библиотекой.
Подпись Developer ID и нотариализация Apple в сборку не входят.
Перед выпуском проверьте подключение ZIP на целевой версии клиента 1С.

# Linux

Готовая контейнерная сборка под Astra Linux 1.8 (glibc 2.36, подходит и для Debian 12,
Ubuntu 24.04) — [docker/astra18](../docker/astra18/README.md): `pwsh docker/astra18/build.ps1`.

- Ставим пакеты Linux:
 ```
vcpkg install librdkafka --triplet  x64-linux-static
vcpkg install protobuf --triplet x64-linux-static
vcpkg install abseil --triplet x64-linux-static
vcpkg install utf8-range --triplet x64-linux-static
vcpkg install boost-property-tree --triplet  x64-linux-static
vcpkg install boost-json --triplet  x64-linux-static
vcpkg install snappy --triplet  x64-linux-static
vcpkg install boost-filesystem --triplet  x64-linux-static
vcpkg install boost-iostreams --triplet  x64-linux-static
vcpkg install boost-program-options --triplet  x64-linux-static
vcpkg install boost-crc --triplet  x64-linux-static
vcpkg install boost-math --triplet  x64-linux-static
vcpkg install boost-format --triplet  x64-linux-static
vcpkg install boost-test --triplet  x64-linux-static
```

В версии для Linux необходимо avro-cpp собрать самостоятельно.
```
wget https://archive.apache.org/dist/avro/avro-1.12.1/avro-src-1.12.1.tar.gz
tar -zxvf avro-src-1.12.1.tar.gz
```
Файл **avro/lang/c++/CMakeLists.txt** необходимо заменить файлом **avro-cpp-linux/CMakeLists.txt** данного проекта. 
Сборка:
 ```
cd /home/source/avro-src-1.12.1/lang/c++
cmake -B . -S . -DCMAKE_TOOLCHAIN_FILE=/home/source/vcpkg/scripts/buildsystems/vcpkg.cmake -DVCPKG_TARGET_TRIPLET=x64-linux-static
make
```

В основном файле CMakeLists.txt проекта надо указать пути до файлов проекта avro и vcpkg. 

Далее сборка внешней компоненты:
 ```
cd /home/source/Simple-Kafka_Adapter
cmake -B . -S . -DCMAKE_TOOLCHAIN_FILE=/home/source/vcpkg/scripts/buildsystems/vcpkg.cmake -DVCPKG_TARGET_TRIPLET=x64-linux-static
make
```




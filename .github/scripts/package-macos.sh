#!/usr/bin/env bash
set -euo pipefail

version=$(sed -nE 's/.*constexpr char Version\[\] = u8"([0-9.]+)";.*/\1/p' src/SimpleKafka1C.h)
[[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]
name="SimpleKafka1C_MacOS_${version//./_}.dylib"
mkdir bundle
lib="bundle/$name"
lipo -create slices/macos-{arm64,x86_64}/libSimpleKafka1C.dylib -output "$lib"
codesign --force --sign - "$lib"
codesign --verify --strict --all-architectures "$lib"
lipo "$lib" -verify_arch arm64 x86_64
lipo -info "$lib"
shasum -a 256 "$lib"

cat > bundle/MANIFEST.XML <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<bundle xmlns="http://v8.1c.ru/8.2/addin/bundle" name="SimpleKafka1C">
  <component os="MacOS" path="$name" type="native" arch="x86_64"/>
  <component os="MacOS" path="$name" type="native" arch="ARM64"/>
</bundle>
EOF

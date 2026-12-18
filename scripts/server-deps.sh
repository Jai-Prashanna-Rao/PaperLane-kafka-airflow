#!/usr/bin/env bash
# Dependency cache on the app's persistent disk. Run inside the Airflow image.
set -euo pipefail
root=${PAPERLANE_HOME:-/data/paperlane}
mkdir -p "$root"
cd "$root"
if [[ ! -f java-21.0.13.1/ready ]]; then
  curl -fsSL --retry 3 -o java.tgz https://github.com/adoptium/temurin21-binaries/releases/download/jdk-21.0.13.1%2B2/OpenJDK21U-jre_x64_linux_hotspot_21.0.13.1_2.tar.gz
  echo "18f44fab9065217f3ba61d0eef8a7b5f3c3713aa7293001b0d4ac10ede3850f0  java.tgz" | sha256sum -c -
  mkdir -p java-21.0.13.1
  tar xzf java.tgz --strip-components=1 -C java-21.0.13.1
  java-21.0.13.1/bin/java -version
  touch java-21.0.13.1/ready
fi
if [[ ! -f kafka-4.3.0/ready ]]; then
  curl -fsSL --retry 3 -o kafka.tgz https://archive.apache.org/dist/kafka/4.3.0/kafka_2.13-4.3.0.tgz
  echo "ee36cf508b519769e253acdfa13add23f405ab42b241ca641589843df6a5c7bc72289301eb410a645ce7cd1cd0fe20921143b9074dfbfe72605943140d4e8cb1  kafka.tgz" | sha512sum -c -
  mkdir -p kafka-4.3.0
  tar xzf kafka.tgz --strip-components=1 -C kafka-4.3.0
  touch kafka-4.3.0/ready
fi
if [[ ! -f client-2.2.15/ready ]]; then
  wheel=kafka_python-2.2.15-py2.py3-none-any.whl
  curl -fsSL --retry 3 -o "$wheel" "https://files.pythonhosted.org/packages/e6/35/e8bfed5425e8fe685bd03ec3f5135ee8b88c11558baa59c0d12fbd2a20ae/$wheel"
  echo "84c0993cd4f7f2f01e92d8104ea9bdf631aff72fc5e6ea62eb3bdf1d56528fc3  $wheel" | sha256sum -c -
  python -m zipfile -e "$wheel" client-2.2.15
  touch client-2.2.15/ready
fi

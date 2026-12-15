FROM python:3.12.3-slim

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        default-jre-headless \
    && apt-get autoremove -yqq --purge \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME = /usr/lib/jvm/default-java

WORKDIR /banking_data_processing_platform

COPY requirements.txt .

# выполняется во время сборки
# -r - читать список пакетов из файла
RUN pip install --no-cache-dir -r requirements.txt

# копируем весь проект внутрь контейнера
COPY . .

# приложение слушает 5000 порт внутри контейнера
EXPOSE 5000
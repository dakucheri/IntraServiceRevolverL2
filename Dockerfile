FROM amazoncorretto:25-alpine

ENV LANG=C.UTF-8
ENV LC_ALL=C.UTF-8

WORKDIR /app

# Копируем сертификат
COPY api.crt /usr/local/share/ca-certificates/api.crt

# ИСПРАВЛЕНИЕ: используем совместимый с ash (Alpine) синтаксис
# Вместо \$(...) используем обратные кавычки `...`, которые поддерживаются в ash
RUN set -eux; \
    CACERTS_PATH=`find /opt/amazon/corretto* -name cacerts | head -n 1`; \
    if [ -z "\$CACERTS_PATH" ]; then echo "ERROR: cacerts not found!"; exit 1; fi; \
    echo "Importing certificate into: \$CACERTS_PATH"; \
    keytool -importcert -trustcacerts -alias api-server -file /usr/local/share/ca-certificates/api.crt -keystore "\$CACERTS_PATH" -storepass changeit -noprompt; \
    keytool -list -v -keystore "\$CACERTS_PATH" -storepass changeit | grep -i "api-server" || echo "Warning: alias not found in list, but import returned success"

COPY target/Revolver-0.2-jar-with-dependencies.jar app.jar

RUN mkdir -p /app/stats
VOLUME ["/app/stats"]

ENV APP_AUTH="Basic aWtvcm5pbG92OiZKX24rdzkxXmo="
ENV APP_CHECK_INTERVAL_MS=60000
ENV APP_PARALLELISM=2
ENV LOGIN_TO_EXECUTOR_ikornilov=319
ENV LOGIN_TO_EXECUTOR_vivanova=581
ENV LOGIN_TO_EXECUTOR_asozonov=61

EXPOSE 8080

CMD ["java", "-Dfile.encoding=UTF-8", "-Dsun.jnu.encoding=UTF-8", "-jar", "app.jar"]
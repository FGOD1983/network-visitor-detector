#!/command/with-contenv bashio
set -e
cd /app
if bashio::services.available "mqtt"; then
  bashio::var.json \
    host "$(bashio::services mqtt "host")" \
    port "^$(bashio::services mqtt "port")" \
    username "$(bashio::services mqtt "username")" \
    password "$(bashio::services mqtt "password")" \
    > /data/mqtt_service.json
  bashio::log.info "Optional MQTT service discovered through Home Assistant Supervisor."
else
  rm -f /data/mqtt_service.json
  bashio::log.info "No optional MQTT service found; MQTT can be configured manually in the app."
fi
exec python3 -u main.py

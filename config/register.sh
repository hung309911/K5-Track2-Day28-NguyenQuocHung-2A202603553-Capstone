#!/bin/bash
set -euo pipefail
curl -fsS -X PUT http://connect:8083/connectors/vin-source/config \
  -H "Content-Type: application/json" --data-binary @- <<JSON >/dev/null
{
  "connector.class":"io.debezium.connector.postgresql.PostgresConnector",
  "tasks.max":"1","database.hostname":"postgres","database.port":"5432",
  "database.user":"cdc","database.password":"$CDC_PASSWORD","database.dbname":"capstone",
  "topic.prefix":"vin","plugin.name":"pgoutput","slot.name":"vin_day28",
  "publication.name":"day28_publication","publication.autocreate.mode":"disabled",
  "table.include.list":"crm.accounts,erp.orders,erp.credit_requests",
  "snapshot.mode":"initial","heartbeat.interval.ms":"10000",
  "key.converter":"org.apache.kafka.connect.json.JsonConverter",
  "value.converter":"org.apache.kafka.connect.json.JsonConverter",
  "key.converter.schemas.enable":"false","value.converter.schemas.enable":"false"
}
JSON
echo "Đã đăng ký vin-source."

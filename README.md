# MQTT PowerLog

A little thingmajig for getting power consumption data from various sources over mqtt and writing them to an InfluxDB.

## How to run

```
INFLUX_URL=http://127.0.0.1:8086 \
INFLUX_ORG=home \
INFLUX_BUCKET=power \
INFLUX_TOKEN="$INFLUX_TOKEN" \
cargo run --release
```

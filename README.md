# MQTT PowerLog

A little thingmajig for getting power consumption data from various sources over mqtt and writing them to an InfluxDB.

## How to run

1. `cp dotenv-example .env`, then edit `.env` according to your needs
2. `docker compose up -d`
3. open the InfluxDB admin web interface ([http://localhost:8086](http://localhost:8086) or wherever you're doing this) and create an API token
4. put that into .env and then `docker compose up -d powerlog` again

or manually:

```
INFLUX_URL=http://localhost:8086 \
INFLUX_ORG=home \
INFLUX_BUCKET=power \
INFLUX_TOKEN="$INFLUX_TOKEN" \
cargo run --release
```

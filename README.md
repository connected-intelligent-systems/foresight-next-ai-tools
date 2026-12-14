# ForeSightNEXT AI tools

Release **0.1.0** connects Kafka telemetry to the [NILM service](https://github.com/connected-intelligent-systems/foresight-next-ai-services)
from AI Services **0.3.0**. The test producer emits synthetic readings. The
aggregator collects 64-minute windows every 20 minutes. The dispatcher sends
them to the configured NILM endpoints and forwards the results to MQTT.

## Run the demo

Use Docker with Buildx and a recent Compose v2 with inline `configs.content`
support. Run commands from this repository's root. The first build needs
access to GitHub, Docker Hub, PyPI, PyTorch, npm and the DFKI model download.

```sh
docker compose up -d --build --wait
docker compose ps
docker compose logs -f aggregator dispatcher test-producer
```

Compose builds all three tools locally. The washing machine service builds
NILM once from an exact Git commit and five household-5 instances share that
image. No additional checkout is required once the pinned commit is on GitHub.

**Local release testing** — while the pinned commit is unpublished or when
working on both repositories, check out the matching Services branch in the
sibling directory and use

```sh
FORESIGHT_SERVICES_CONTEXT=../foresight-next-ai-services docker compose up -d --build --wait
```

To keep the override, copy [.env.example](.env.example) to `.env` and uncomment
`FORESIGHT_SERVICES_CONTEXT`. If the Services history is rewritten, update the
full commit in [docker-compose.yaml](docker-compose.yaml) before publishing Tools.

The test producer targets the kettle and dishwasher. Washing machine,
fridge-freezer and microwave are also available. Check the microwave and
observe MQTT messages with

```sh
curl -fsS http://127.0.0.1:8000/health
docker compose exec mqtt mosquitto_sub -t 'v1/gateway/#' -v
```

The first final window takes time. To stop the stack while keeping Kafka data,
run `docker compose down`.

### Ports and broker configuration

- Only Kafka (`127.0.0.1:9094`) and microwave NILM (`127.0.0.1:8000`) publish
  host ports. Override `KAFKA_HOST_PORT` and `NILM_HOST_PORT` in `.env`.
- The demo uses Apache Kafka in KRaft mode with a new `kafka-data-v2` volume.
  Existing Bitnami volumes remain untouched. Data is not migrated automatically.
- The anonymous Mosquitto demo broker is internal to the Compose network.
  For an external broker set `MQTT_HOST`, `MQTT_PORT`, `MQTT_USERNAME`,
  `MQTT_PASSWORD` and `MQTT_ENABLE_TLS` as appropriate. Keep credentials out
  of Git. The local demo broker remains available for testing.
- Use only trusted Kafka producers. The dispatcher posts measurement data to
  the URLs supplied in messages. The demo brokers are for local testing.

## Build and deploy separately

```sh
./build-images.sh
```

This loads native CPU images tagged `localhost/foresight-next-ai-tools/<name>:0.1.0`
for `aggregator`, `dispatcher` and `test-producer`. It writes `.generated/images.env`
for Compose and `.generated/{aggregator,dispatcher}.yaml` for [AI Charts](https://github.com/connected-intelligent-systems/foresight-next-ai-charts)
0.2.0. The test producer is a Compose-only demo component.

Only `--registry` pushes images. Authenticate first and install `jq`.
Use a multi-platform Buildx builder for the following example or omit
`--platform` to use the builder default.

```sh
./build-images.sh --registry registry.example.org/foresight \
  --platform linux/amd64,linux/arm64 --output .generated/registry
helm upgrade --install aggregator ../foresight-next-ai-charts/charts/aggregator \
  -f .generated/registry/aggregator.yaml --set kafka.broker_address=kafka:9092
```

For a prebuilt Compose deployment, generate registry settings in AI Services
as well. The two env files must refer to accessible images. Use `--no-build`
with the generated digest references.

```sh
FORESIGHT_PULL_POLICY=missing docker compose \
  --env-file .generated/registry/images.env \
  --env-file ../foresight-next-ai-services/.generated/registry/images.env \
  up -d --no-build --wait
```

## Tests

Run `./scripts/test-build-images.sh` for offline CLI tests with a mock Docker
command and real `jq`. After the demo images have been built, stop the demo
to free the host ports. Use a fresh project for the pipeline test. It sends
historical synthetic events, which may be discarded if live readings have
already advanced Kafka event time.

```sh
docker compose -p foresight-smoke up -d --wait --no-build aggregator dispatcher kettle-household-5
docker compose -p foresight-smoke exec -T dispatcher python - < scripts/test-pipeline.py
docker compose -p foresight-smoke down --volumes
```

The final command removes the test project's Kafka data. The test requires the
default local demo brokers and checks the MQTT response for a unique device.

## License and credits

[MIT](LICENSE) · [Notice](NOTICE.md) · [Third-party notices](THIRD_PARTY_NOTICES.md)

Sebastian Alberternst <sebastian.alberternst@dfki.de>

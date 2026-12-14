# Runtime and demo dependencies

The [MIT license](LICENSE) covers the original project code. Third-party
components retain their own licenses.

## Python tools

- [Quix Streams](https://github.com/quixio/quix-streams) 2.3.3 and
  [confluent-kafka](https://github.com/confluentinc/confluent-kafka-python)
  use Apache-2.0. See the installed notices for the Kafka native client.
- [RocksDict](https://github.com/RocksDict/RocksDict) declares MIT. Check
  its bundled native dependencies separately.
- The dispatcher uses [Paho MQTT](https://github.com/eclipse-paho/paho.mqtt.python)
  2.1.0 (EPL-2.0 or BSD-3-Clause), Requests (Apache-2.0) and certifi (MPL-2.0).
- The installed orjson 3.13.0 package declares `MPL-2.0 AND (Apache-2.0 OR MIT)`.

See [Apache-2.0](licenses/Apache-2.0.txt), [EPL-2.0](licenses/EPL-2.0.txt)
and [MPL-2.0](licenses/MPL-2.0.txt). Each Python image includes installed
versions, upstream license metadata and notice paths under
`/usr/share/doc/foresight-next-ai-tools/python-packages.json`.
Metadata can be incomplete. Check the original package files and any bundled
libraries for the build you intend to redistribute.

## Test producer

The [npm lockfile](test_producer/package-lock.json) pins env-var 7.5.0 and
KafkaJS 2.2.4 (MIT). Their license files are in `/app/node_modules/env-var/`
and `/app/node_modules/kafkajs/` in the test-producer image.

## Base images and demonstration stack

The Dockerfiles use the official Python and Node.js images. See the base
image notices and `/usr/share/doc/*/copyright` for Debian packages.
Compose runs [Apache Kafka](https://kafka.apache.org/) and
[Eclipse Mosquitto](https://mosquitto.org/) as separate upstream images.
See [AI Services](https://github.com/connected-intelligent-systems/foresight-next-ai-services)
for the NILM model archive, checksum and license assumptions. The archive is
used by the NILM image only.

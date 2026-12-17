# IndraMQTT on Docker Hub

`indusstack/indramqtt:2026.11.0-beta.1` is the pinned Beta 2026.11 image.
The image contains the IndraMQTT broker and `indra` operator CLI, with the full
connector feature set. The beta is for single-node evaluation.

```sh
git clone https://github.com/Indus-Stack/indramqtt.git
cd indramqtt
git checkout v2026.11.0-beta.1
docker pull indusstack/indramqtt:2026.11.0-beta.1
export INDRA_ADMIN_INITIAL_PASSWORD="<choose-a-strong-password>"
docker compose up -d --no-build --wait
curl -fsS http://localhost:18083/healthz
```

The Compose example exposes MQTT on port 1883, WebSocket on 8083, and binds the
management API to `127.0.0.1:18083`. It permits anonymous MQTT clients for
evaluation; protect the ports and supply a strong `INDRA_ADMIN_INITIAL_PASSWORD`
(at least 8 characters with a letter and a digit) on first boot. The [release notes](https://github.com/Indus-Stack/indramqtt/blob/v2026.11.0-beta.1/RELEASE_NOTES_2026.11.md) list current limits,
and the [Compose guide](https://github.com/Indus-Stack/indramqtt/blob/v2026.11.0-beta.1/deploy/compose/README.md) covers login and an MQTT round
trip. Pin the versioned image tag for deployments.

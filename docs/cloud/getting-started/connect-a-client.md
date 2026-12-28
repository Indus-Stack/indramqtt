---
title: "Connect a client"
description: "Connect an MQTT client to IndraMQTT Cloud over TLS 1.3 on port 8883 using namespace-scoped credentials."
---

# Connect a client

Use this guide to connect an MQTT 5.0 client to an IndraMQTT Cloud deployment over TLS 1.3 and send your first message.

![Cloud MQTT client TLS 1.3 connection flow to mqtt.indramqtt.com port 8883 with namespace and username authentication](../assets/svg/connect-mqtt-client.svg)

_Overview: The client opens a TLS 1.3 connection to `mqtt.indramqtt.com:8883`, authenticates with `<namespace>/<username>`, and exchanges messages inside its isolated namespace._

```mermaid
flowchart LR
    Client["MQTT Client"] -- "TLS 1.3 (:8883)" --> Broker["mqtt.indramqtt.com"]
    Broker -- "Check <namespace>/<username>" --> Auth["Tenant Auth & ACL"]
    Auth -- "CONNACK 0x00" --> PubSub["Subscribe & Publish"]
```

## Before you start

- Sign in to IndraMQTT Cloud. See [Sign in and switch organizations](./sign-in-and-organizations.md).
- Create a Mode A deployment. See [Deploy a Mode A broker](./deploy-mode-a-broker.md).
- Install `mosquitto_sub` and `mosquitto_pub`, or Node.js 18+ with the `mqtt` package.

## Connection parameters

| Transport | URL / Endpoint | Notes |
|---|---|---|
| MQTT over TLS | `mqtts://mqtt.indramqtt.com:8883` | TLS 1.3 required. |
| MQTT over secure WebSocket (WSS) | `wss://mqtt.indramqtt.com:443/mqtt` | Same certificate, `<namespace>/<username>` login, ACLs, and limits. |
| Plain MQTT (`1883`) and plain WS (`8083`) | Not offered | Credentials and message data are not encrypted. |

| Parameter | Value | Notes |
|---|---|---|
| Host | `mqtt.indramqtt.com` | Managed Cloud TLS endpoint. |
| Port | `8883` (TLS) or `443` (WSS) | Use `/mqtt` as the WebSocket path. |
| Protocol | MQTT `5.0` | MQTT `3.1.1` is also supported. |
| Username | `<namespace>/<username>` | Prefix your username with the deployment namespace and `/`. |
| Password | Your credential password | Stored in `MQTT_PASSWORD` in the examples below. |

## Create MQTT credentials in the Console

1. Click **Access** in the left navigation sidebar.
2. Click **Authentication**.
3. Click the **Tenant MQTT users** tab.
4. Enter your deployment namespace in **Tenant namespace**.
5. Enter a username in **MQTT username**.
6. Enter a strong password in **MQTT password**.
7. Click **Create tenant user**.
8. Copy the password to a safe place.

## Connect with Mosquitto CLI

Export your password as an environment variable before you run the commands.

```bash no-test
# Placeholder environment variable for the user's Cloud MQTT password.
export MQTT_PASSWORD='your-password-here'
```

Start a subscriber in one terminal:

```bash no-test
# Illustrative command; requires a live IndraMQTT Cloud deployment and credentials.
mosquitto_sub -h mqtt.indramqtt.com -p 8883 --tls-version tlsv1.3 -V mqttv5 -u '<namespace>/<username>' -P "$MQTT_PASSWORD" -t 'sensors/demo'
```

Publish a test message from a second terminal:

```bash no-test
# Illustrative command; requires a live IndraMQTT Cloud deployment and credentials.
mosquitto_pub -h mqtt.indramqtt.com -p 8883 --tls-version tlsv1.3 -V mqttv5 -u '<namespace>/<username>' -P "$MQTT_PASSWORD" -t 'sensors/demo' -m 'hello-indramqtt'
```

## Connect with Node.js

Install the `mqtt` package if you do not have it:

```bash no-test
# Client dependency installation step; requires network access to npm.
npm install mqtt
```

Save the following script as `connect.js` and run it with `MQTT_PASSWORD` set:

```js
import mqtt from 'mqtt';

const client = mqtt.connect('mqtts://mqtt.indramqtt.com:8883', {
  protocolVersion: 5,
  username: '<namespace>/<username>',
  password: process.env.MQTT_PASSWORD,
});

client.on('connect', () => {
  console.log('Connected to IndraMQTT Cloud');
  client.subscribe('sensors/demo', (err) => {
    if (!err) {
      client.publish('sensors/demo', 'hello-indramqtt');
    }
  });
});

client.on('message', (topic, payload) => {
  console.log(`${topic}: ${payload.toString()}`);
  client.end();
});

client.on('error', (err) => {
  console.error('Connection error:', err.message);
  client.end();
});
```


## Connect with WebSocket

Use MQTT over secure WebSocket (WSS) for browser apps or networks that block port `8883`. Port `443` passes most company firewalls.

![Connection panel showing MQTT over TLS on port 8883 and WebSocket over TLS on port 443 with the /mqtt path](../assets/svg/wss-connection-panel.svg)

- **URL:** `wss://mqtt.indramqtt.com:443/mqtt`
- **Path:** `/mqtt`
- **Username:** `<namespace>/<username>`
- **Password:** Your credential password (never commit it to code).

Connect from a browser or Node.js with `mqtt.js`:

```js
import mqtt from 'mqtt';

const client = mqtt.connect('wss://mqtt.indramqtt.com:443/mqtt', {
  protocolVersion: 5,
  username: '<namespace>/<username>',
  password: '<YOUR_PASSWORD>',
});

client.on('connect', () => {
  client.subscribe('sensors/demo', { qos: 1 }, (err) => {
    if (!err) {
      client.publish('sensors/demo', 'hello-wss', { qos: 1 });
    }
  });
});

client.on('message', (topic, payload) => {
  console.log(`${topic}: ${payload.toString()}`);
  client.end();
});
```

## Check that it works

When the subscriber receives the published message, it prints:

```output
hello-indramqtt
```

If the broker refuses the connection or returns a reason code, look up the code in [Error codes](../../reference/error-codes.md).

## Next steps

- Configure authentication and ACL rules in [Authentication and authorization](../access/authentication-and-authorization.md).
- Inspect connected sessions in [Overview and clients](../broker/overview-and-clients.md).
- Review API and MQTT v5 reason codes in [Error codes](../../reference/error-codes.md).

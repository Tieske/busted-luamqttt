# CHANGELOG

## Versioning

This library is versioned based on Semantic Versioning ([SemVer](https://semver.org/)).

#### Version scoping

The scope of what is covered by the version number excludes:

- error messages; the text of the messages can change, unless specifically documented.

#### Releasing new versions

- create a release branch
- update the changelog below
- update version and copyright-years in `./LICENSE.md` and `./src/busted-luamqttt/init.lua` (in doc-comments
  header, and in module constants)
- create a new rockspec and update the version inside the new rockspec:<br/>
  `cp busted-luamqttt-scm-1.rockspec ./rockspecs/busted-luamqttt-X.Y.Z-1.rockspec`
- test: run `make test` and `make lint`
- clean and render the docs: run `make clean` and `make docs`
- commit the changes as `release X.Y.Z`
- push the commit, and create a release PR
- after merging tag the release commit with `X.Y.Z`
- upload to LuaRocks:<br/>
  `luarocks upload ./rockspecs/busted-luamqttt-X.Y.Z-1.rockspec --api-key=ABCDEFGH`
- test the newly created rock:<br/>
  `luarocks install busted-luamqttt`

## Version history

### Version 0.6.0, released 27-Dec-2026

- `RealBroker.start_if_available(opts)`/`RealBroker.unavailable_reason(broker, err)`:
  new; wraps the pcall-new/pcall-start dance and the `pending(...)`-on-
  unavailable guard, so specs that should skip gracefully when no real
  broker is available don't hand-roll that themselves.
- `FakeBroker4:find_connection(client_id)`/`FakeBroker5:find_connection(client_id)`:
  new; looks up a connected client's connection object (e.g. to inspect
  its `subscriptions`), without reaching into `broker.connections`
  directly.

### Version 0.5.0, released 27-Dec-2026

- `force_reconnect(client, reason)`: new; drops `client`'s connection and
  clears its reconnect backoff, so a spec can test reconnect behaviour
  without waiting out luamqtt's real 30s default backoff delay.

### Version 0.4.0, released 27-Dec-2026

- `connect(broker_or_uri, id, opts, timeout)`: new; creates an
  `mqtt.client`, connects it to a fake broker (via its `:connector()`) or
  a real broker (via its `uri` string), and waits for the `"connect"`
  event, replacing the hand-rolled "create a client, wait for connect"
  dance that was independently duplicated across this repo's own spec
  suite.

### Version 0.3.0, released 26-Dec-2026

- `Recorder:history(topic)`: now returns full records
  (`{ topic, payload, packet }`, the same shape `wait_for` returns)
  instead of bare payload strings. Fixes a bug where a message with a
  `nil` payload (a zero-length MQTT payload, e.g. a cleared retained
  topic) silently vanished from the history instead of occupying a slot.
  **Breaking change** (acceptable pre-1.0).
- `Recorder:wait_for_next(topic, after, timeout)`: new; waits for the
  record after a given position, regardless of payload -- lets callers
  wait for "the next message on this topic" without needing to know (or
  be able to express) that its payload is `nil`.

### Version 0.2.0, released 26-Dec-2026

- `Recorder`: pub/sub assertion helper built on a connected client,
  exposing `subscribe`/`wait_for`/`history`/`count`, replacing hand-rolled
  `on("subscribe")`/`on("message")` boilerplate in specs

### Version 0.1.0, released 19-Dec-2026

- initial release
- `fake_broker4`: in-process, network-free fake MQTT v3.1.1 broker, with
  real `+`/`#` wildcard topic routing across multiple connected fake clients
- `fake_broker5`: in-process fake MQTT v5.0 broker, with reason codes and
  `properties`/`user_properties` pass-through
- `real_broker`: one-line local broker (docker/podman), for conformance
  testing against a real MQTT broker

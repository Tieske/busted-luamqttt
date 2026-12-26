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

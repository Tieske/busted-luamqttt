# Fake vs. real broker

Both brokers give you a running MQTT broker to test a client against; which
one to reach for depends on what the test needs to prove.

## Using the fake broker

Use it for ordinary pub/sub tests: does a subscriber receive what was
published, does a wildcard subscription match, does unsubscribing stop
delivery. No network, no broker process, fast enough to use in every test.

```lua
local FakeBroker = require "busted-luamqttt.fake_broker"

local broker = FakeBroker.new()
local client = mqtt.client{
  id = "my-client",
  uri = "fake-broker", -- ignored; the fake broker doesn't use it
  clean = true,
  connector = broker:connector(),
}
mqtt_loop.add(client)
-- ... subscribe, publish, assert ...
broker:stop()
```

Each call to `broker:connector()` returns a connector for one more client on
the same broker — call it once per client to test multiple clients talking
to each other.

`broker:disconnect(client_id)` simulates the broker dropping one specific
client's connection, for testing reconnect/close handling.

## Using the real broker

Use it for the smaller set of tests that should be checked against an
actual broker, not a stand-in for one — a conformance check that the fake
broker behaves the same way a real one does, for example.

```lua
local RealBroker = require "busted-luamqttt.real_broker"

local broker = RealBroker.new()
local info = broker:start() -- {uri = "127.0.0.1:<ephemeral port>"}
local client = mqtt.client{ id = "my-client", uri = info.uri, clean = true }
mqtt_loop.add(client)
-- ... test against the real broker ...
broker:stop()
```

`broker:start()` needs `docker` or `podman` on `PATH`, and pulls
`eclipse-mosquitto:2` the first time it runs. See
`spec/03-conformance_spec.lua` for a suite that runs the same scenarios
against both brokers, skipping the real one with `pending(...)` when no
container engine is available.

## How the fake broker works

Only the *connector* is faked — the byte-level `send`/`receive`/`connect`
interface luamqtt's `mqtt.connector.*` modules implement. The Copas loop
integration (`mqtt.loop.copas`) runs completely unmodified against it, and
packets are encoded and decoded through `mqtt.protocol4`, luamqtt's own real
codec — so a test using the fake broker still exercises luamqtt's actual
wire protocol, just not a real socket. Wildcard subscription matching
reuses `mqtt.compile_topic_pattern` for the same reason: matching stays
identical to what a real luamqtt client expects, instead of depending on a
second, hand-rolled understanding of `+`/`#` semantics.

The connector's `receive()` briefly pauses (`copas.pause`) when nothing is
queued yet for a connection, mirroring the small wait a real blocking
socket read would impose. Without that pause, an idle connection would spin
its coroutine with no yield at all, starving every other coroutine in the
scheduler.

## Limitations

- QoS 2, persistent sessions, retained messages, the `will` message,
  authentication checks, and MQTT v5.0 are not implemented by the fake
  broker — only MQTT v3.1.1's QoS 0/1 pub/sub is. Reach for the real broker
  for any test that needs them today; see
  [Future work](03-future-work.md.html) for notes on implementing any of
  them in the fake broker instead, if that ever becomes worth it.
- The real broker needs `$HOME`-shared storage, not `/tmp`. Its config file
  is written under `$HOME/.cache/busted-luamqttt/`, not the system's temp
  directory — on macOS, Docker Desktop's and Podman's VMs don't bind-mount
  `/tmp` into the VM by default, so a config file written there can't be
  mounted into the container.

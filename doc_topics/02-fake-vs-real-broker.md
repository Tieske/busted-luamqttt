# Fake vs. real broker

Both brokers give you a running MQTT broker to test a client against; which
one to reach for depends on what the test needs to prove.

## Using the fake broker

Use it for ordinary pub/sub tests: does a subscriber receive what was
published, does a wildcard subscription match, does unsubscribing stop
delivery. No network, no broker process, fast enough to use in every test.

There are two fake brokers, one per MQTT protocol version —
`FakeBroker4` (v3.1.1) and `FakeBroker5` (v5.0). See
[fake broker: v3.1.1 vs v5.0](03-fake-broker-v4-vs-v5.md.html) for which one
to use; everything below applies to both alike, shown here with
`FakeBroker4`:

```lua
local FakeBroker4 = require "busted-luamqttt.fake_broker4"

local broker = FakeBroker4.new()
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
`eclipse-mosquitto:2` the first time it runs. It works with either protocol
version — pass `version = 5` to `mqtt.client` the same way you would against
any other real broker. See `spec/03-conformance_spec.lua` and
`spec/05-conformance_v5_spec.lua` for suites that run the same scenarios
against both the fake and real brokers, skipping the real one with
`pending(...)` when no container engine is available.

## How the fake brokers work

Only the *connector* is faked — the byte-level `send`/`receive`/`connect`
interface luamqtt's `mqtt.connector.*` modules implement. The Copas loop
integration (`mqtt.loop.copas`) runs completely unmodified against it, and
packets are encoded and decoded through `mqtt.protocol4`/`mqtt.protocol5`,
luamqtt's own real codecs — so a test using a fake broker still exercises
luamqtt's actual wire protocol, just not a real socket. Wildcard
subscription matching reuses `mqtt.compile_topic_pattern` for the same
reason: matching stays identical to what a real luamqtt client expects,
instead of depending on a second, hand-rolled understanding of `+`/`#`
semantics.

The connector's `receive()` briefly pauses (`copas.pause`) when nothing is
queued yet for a connection, mirroring the small wait a real blocking
socket read would impose. Without that pause, an idle connection would spin
its coroutine with no yield at all, starving every other coroutine in the
scheduler.

## Limitations

- QoS 2, persistent sessions, retained messages, the `will` message, and
  authentication checks are not implemented by either fake broker — only
  QoS 0/1 pub/sub is. Reach for the real broker for any test that needs
  them today; see [Future work](04-future-work.md.html) for notes on
  implementing any of them instead, if that ever becomes worth it.
  `FakeBroker5` has its own additional limitations on top of these — see
  [fake broker: v3.1.1 vs v5.0](03-fake-broker-v4-vs-v5.md.html).
- The real broker needs `$HOME`-shared storage, not `/tmp`. Its config file
  is written under `$HOME/.cache/busted-luamqttt/`, not the system's temp
  directory — on macOS, Docker Desktop's and Podman's VMs don't bind-mount
  `/tmp` into the VM by default, so a config file written there can't be
  mounted into the container.

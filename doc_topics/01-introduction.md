# Introduction

Testing code that talks MQTT usually forces a choice: stand up a real
broker for every test run (slow, flaky, needs cleanup), or hand-roll a stub
for luamqtt's wire protocol yourself. `busted-luamqttt` removes both costs
— a fake broker for fast, network-free multi-client pub/sub tests, or a
real local one for the few scenarios that should run against the genuine
article.

See the included examples:
[fake broker, v3.1.1](../examples/fake_broker4_pubsub_spec.lua.html),
[fake broker, v5.0](../examples/fake_broker5_pubsub_spec.lua.html),
[real broker](../examples/real_broker_pubsub_spec.lua.html),
[Recorder](../examples/recorder_pubsub_spec.lua.html),
[force_reconnect](../examples/force_reconnect_spec.lua.html).

## Installation

    luarocks install busted-luamqttt

## Setup

`busted-luamqttt` depends on
[`busted-copas`](https://github.com/Tieske/busted-copas): both brokers
yield into a real Copas loop, so your tests need to run inside one. Add a
single line to your project's `.busted` file:

```lua
-- .busted
return {
  default = {
    lua = "busted-copas",
    -- ...your other settings stay as they were
  },
}
```

From here on, run your tests exactly as before:

    busted

## Fake vs. real broker

- `FakeBroker4` / `FakeBroker5` — an in-process broker, for everyday pub/sub
  tests. Nothing touches the network; a test suite with dozens of these
  runs in milliseconds.
- `RealBroker` — a local `docker`/`podman` container, for the smaller set
  of tests that should be checked against a genuine broker.

See [Fake vs. real broker](02-fake-vs-real-broker.md.html) for how to pick
between a fake and a real broker, usage snippets, and their respective
limitations; see
[fake broker: v3.1.1 vs v5.0](03-fake-broker-v4-vs-v5.md.html) for which
protocol version's fake broker to use.

## Compatibility

- Lua 5.2 – 5.5
- Copas >= 4.12.0
- busted-copas >= 0.1.0

Lua 5.1 and LuaJIT are not supported, matching `busted-copas`'s own floor —
see its docs for why.

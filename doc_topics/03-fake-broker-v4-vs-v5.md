# Fake broker: v3.1.1 vs v5.0

There are two fake brokers, one per MQTT protocol version. Pick whichever
matches the `version` your client under test is configured with —
`FakeBroker4` for a client using `mqtt.protocol4` (the default,
`version = 4` or unset), `FakeBroker5` for one using `version = 5`. A test
suite that needs to cover both can run the same scenario against each, the
way `spec/03-conformance_spec.lua` and `spec/05-conformance_v5_spec.lua` do
for the real broker.

```lua
local FakeBroker5 = require "busted-luamqttt.fake_broker5"

local broker = FakeBroker5.new()
local client = mqtt.client{
  id = "my-client",
  uri = "fake-broker", -- ignored; the fake broker doesn't use it
  version = 5,
  clean = true,
  connector = broker:connector(),
}
mqtt_loop.add(client)
-- ... subscribe, publish, assert ...
broker:stop()
```

Everything [Fake vs. real broker](02-fake-vs-real-broker.md.html) says
about `FakeBroker4` — connectors, `disconnect()`, pub/sub routing, wildcard
matching, what's out of scope (QoS 2, persistent sessions, retained
messages, the `will` message, authentication) — applies equally to
`FakeBroker5`. This page covers only what differs between the two.

## What `FakeBroker5` adds

- **Reason codes.** CONNACK, SUBACK, UNSUBACK and PUBACK all carry a
  `rc` reason code, as MQTT v5.0 requires (v3.1.1's PUBACK has no `rc` at
  all, and its UNSUBACK has no payload at all). `FakeBroker5` always
  replies with the success code for each — `0x00` on CONNACK/PUBACK/UNSUBACK,
  and the granted-QoS value (`0x00`/`0x01`/`0x02`, which double as the v5
  success reason codes) on SUBACK. It never generates a failure reason
  code for anything — see "Narrow reason codes" below.
- **Properties and user properties.** `args.properties` and
  `args.user_properties` on a PUBLISH are forwarded to subscribers
  unexamined — `FakeBroker5` doesn't read, validate or act on any
  property's content (e.g. `content_type`, `response_topic`,
  `correlation_data`, `message_expiry_interval`). It's a pass-through, not
  an implementation of what any property means.

## Narrow reason codes (a deliberate scope decision)

`FakeBroker5` only ever replies with the success reason code on every
packet type — it never rejects a CONNECT, SUBSCRIBE, UNSUBSCRIBE or
PUBLISH with a failure code. This was a deliberate choice (made while
grilling the design for v5.0 support, not an oversight): the fake broker's
whole purpose is fast, happy-path pub/sub testing, and a comprehensive
reason-code matrix would be a large surface area with very little of it
actually exercised by real tests. Reach for `RealBroker` for a test that
needs to see a specific rejection reason code.

### Known real-broker divergence: PUBACK `0x10`

A real MQTT v5.0 broker (e.g. Mosquitto) PUBACKs a QoS ≥ 1 publish with
reason code `0x10` ("No matching subscribers") instead of `0x00`
("Success") when nobody is currently subscribed to the published topic —
this is correct, specified behaviour, not a bug. `FakeBroker5` always
replies `0x00` regardless of whether a subscriber exists, since
implementing subscriber-presence tracking for PUBACK purposes would be new
scope beyond pass-through routing. A test that needs both brokers to agree
should publish only after a subscriber exists (see
`spec/05-conformance_v5_spec.lua`'s PUBACK scenario for exactly this
pattern) rather than relying on the no-subscriber case, where the two
brokers disagree.

## What's still out of scope in `FakeBroker5`

On top of everything `FakeBroker4` already leaves out, `FakeBroker5` also
doesn't implement `AUTH` (enhanced authentication), topic aliases, or
shared subscriptions (`$share/...`) — see
[Future work](04-future-work.md.html) for notes on each, if a real test
need for one shows up.

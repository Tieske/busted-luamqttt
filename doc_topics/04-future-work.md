# Future work

Optional backlog for `FakeBroker4`/`FakeBroker5` — not a roadmap, just
things they deliberately don't do today (see
[Fake vs. real broker](02-fake-vs-real-broker.md.html#Limitations) and
[fake broker: v3.1.1 vs v5.0](03-fake-broker-v4-vs-v5.md.html)), written up
in enough detail that an agent or contributor picking one up later doesn't
have to re-derive the context first. Each item is self-contained: read its
own section, not the others, to start.

None of these are implemented in either fake broker today, so none are
planned unless a concrete test need shows up. If one does, `RealBroker`
already covers it today (a real `eclipse-mosquitto` speaks all of this);
only reach for implementing it in a fake broker if the slowness or
container dependency of the real one actually becomes a problem for that
test.

## QoS 2

**Problem**: `FakeBroker4`/`FakeBroker5` only implement QoS 0 delivery
semantics. `_route_publish` (`src/busted-luamqttt/fake_broker4.lua`,
mirrored in `fake_broker5.lua`) hardcodes `qos = 0` on every delivered
PUBLISH regardless of the subscriber's granted QoS, and `_handle`'s PUBLISH
branch only ever sends a PUBACK (QoS 1 acknowledgement) — never the
PUBREC/PUBREL/PUBCOMP exchange QoS 2 requires.

**Why it might matter**: a test that needs to verify QoS-2-specific
behaviour in the code under test (e.g. exactly-once delivery guarantees,
duplicate suppression) can't exercise that against either fake broker
today.

**Suggested approach**: QoS 2 is a 4-packet handshake per message
(PUBLISH → PUBREC → PUBREL → PUBCOMP) with message-id-keyed state on both
sides. The broker side needs to track, per connection, which packet ids are
mid-handshake and reject/ignore out-of-order PUBREL. Both `mqtt.protocol4`
and `mqtt.protocol5` already encode/decode PUBREC/PUBREL/PUBCOMP (it's
bidirectional, see the modules' docstrings), so no protocol work is
needed — only the broker-side state machine in `_handle`, once per module.

**Open questions**: does `_route_publish` need to downgrade a QoS 2 publish
to whatever QoS each individual subscriber granted (a real broker does
this per-subscriber), or is matching the publisher's QoS on every delivery
good enough for the tests that would use this?

## Persistent sessions

**Problem**: every CONNECT gets `sp = false` (session present) hardcoded in
`_handle`'s CONNACK reply, and a connection's `subscriptions` table always
starts empty in `connector:connect()`. There is no concept of a client id
surviving across a disconnect/reconnect, and `clean`/`clean=false` from the
client's CONNECT packet is parsed by luamqtt but never read by the broker.

**Why it might matter**: testing reconnect logic that relies on the broker
resuming prior subscriptions (`clean=false`) rather than starting fresh —
e.g. a device that expects to keep receiving messages published while it
was briefly disconnected, without re-subscribing.

**Suggested approach**: keyed by `client_id` (not by connection object,
since the whole point is surviving the old connection's death), the broker
needs a session store: `{ [client_id] = { subscriptions = {...} } }`, kept
on `FakeBroker4`/`FakeBroker5` itself rather than per-connection. On
CONNECT, look up `packet.clean` (already parsed by both codecs) — if false
and a prior session exists, restore its subscriptions and reply `sp = true`; otherwise
start fresh and reply `sp = false`. Needs a decision on when a session
should expire (a real broker keeps it until `session_expiry_interval`
elapses, or forever pre-v5) — simplest for a test tool is probably
"persists until `broker:stop()`", skipping expiry entirely.

**Open questions**: does this also need to queue QoS 1 messages published
while the client was disconnected, to deliver them on reconnect? That's
arguably a bigger, separate feature on top of just remembering
subscriptions — worth scoping down to "subscriptions survive reconnect"
first and seeing if a real test need asks for more.

## Retained messages

**Problem**: `packet.retain` is read and forwarded on live delivery
(`_route_publish` passes `retain = packet.retain` through to currently
subscribed clients), but a retained PUBLISH is never stored, and a new
SUBSCRIBE never triggers a replay of the last retained message on a
matching topic. `_handle`'s SUBSCRIBE branch only records the subscription
and replies SUBACK — nothing else.

**Why it might matter**: testing the common MQTT pattern of a device
publishing retained state (e.g. "online"/"offline") that a client should
see immediately on subscribing, before any new publish happens.

**Suggested approach**: a `retained` table on `FakeBroker4`/`FakeBroker5` keyed by exact
topic (`{ [topic] = {payload = ..., qos = ...} }`), written to (or cleared
from, on an empty-payload retained publish — see MQTT v3.1.1 §3.3.1.3) by
any PUBLISH with `retain = true`, independent of routing to live
subscribers. On SUBSCRIBE, after sending SUBACK, iterate the retained table
and deliver (with `retain = true` on the delivered packet, per spec) any
entry whose topic matches the new subscription's filter, using the same
`topic_matches` helper already used for live routing.

**Open questions**: none significant — this one is fairly self-contained
and the existing `topic_matches`/`_deliver` machinery covers most of it.

## The `will` message

**Problem**: `packet.will` is fully parsed by both `mqtt.protocol4` and
`mqtt.protocol5` (topic, payload, qos, retain) but `_handle`'s CONNECT
branch never reads it or stores it on the connection. No code path ever
publishes it.

**Why it might matter**: testing that other clients get notified (via the
will) when a device disconnects uncleanly — e.g. a "device went offline"
dashboard update that depends on the broker publishing the will rather than
the device cleanly disconnecting first.

**Suggested approach**: store `packet.will` on the connection in the
CONNECT branch. On an *ungraceful* close only — i.e. not the existing
client-initiated DISCONNECT path (`_handle`'s DISCONNECT branch, which
already closes with `reason = nil` precisely because it's graceful and
*shouldn't* trigger the will) — route the stored will through the same
`_route_publish` used for ordinary PUBLISH packets, then proceed with the
close. `FakeBroker4:disconnect()`/`FakeBroker5:disconnect()` (the test-control hook that simulates a
broker-initiated drop) is the other natural trigger point, since it's
already modelling an abnormal termination from the client's perspective.

**Open questions**: should a will set with `retain = true` also populate
retained-message storage (see above) when it fires? A real broker does
this; whether it matters here depends on whether retained-message support
ever gets built.

## Authentication checks

**Problem**: `packet.username`/`packet.password` are fully parsed by both
codecs but `_handle`'s CONNECT branch ignores them — every CONNECT is
accepted with reason code 0 regardless of credentials.

**Why it might matter**: testing that the code under test correctly
handles a broker *rejecting* a connection (`rc = 4`/`5`, "bad username or
password" / "not authorized") — for example a client's retry/backoff logic
after an auth failure, which a trivially-always-accepting fake broker can
never provoke.

**Suggested approach**: add an optional `credentials` table to
`FakeBroker4.new(opts)`/`FakeBroker5.new(opts)` (e.g.
`{ [username] = password }`); if provided, CONNECT checks
`packet.username`/`packet.password` against it and replies CONNACK with a
rejection reason code (and closes the connection, per spec — a rejected
CONNECT is always followed by the broker closing the connection) rather
than success on a mismatch — `4`/`5` ("bad username or password"/"not
authorized") in v3.1.1, `0x86`/`0x87` in v5.0. If no `credentials` table is
given, keep today's behaviour (accept everyone) so this stays opt-in and
doesn't break any existing test.

**Open questions**: none significant — this is a small, additive change
with a clear existing precedent (`_handle`'s CONNACK already supports
arbitrary `rc` values; nothing elsewhere assumes `rc == 0`).

## AUTH (enhanced authentication)

**Problem**: `FakeBroker5` doesn't implement the MQTT v5.0 `AUTH` packet
(`packet_type.AUTH = 15` in `mqtt.protocol`, encoded/decoded by
`mqtt.protocol5` but with no v3.1.1 equivalent at all) — the
re-authentication/challenge-response exchange that can extend or follow a
CONNECT (e.g. SASL-style mechanisms). `_handle` has no AUTH branch, and
`FakeBroker5.new(opts)` has no way to configure an auth method.

**Why it might matter**: only if a project using `busted-luamqttt` actually
needs to test client behaviour around enhanced authentication challenges.
No current user of this library does — this is MQTT v5's least commonly
used feature in practice.

**Suggested approach**: would need an `auth_method`/`auth_data` round in
`_handle`'s CONNECT branch (a client can set `properties.authentication_method`
on CONNECT to start the exchange) plus a new AUTH branch that can reply with
further AUTH packets or a final CONNACK/DISCONNECT, keyed on whatever
challenge-response scheme the test wants to simulate.

**Open questions**: is this worth building before a real user asks for it?
Speculative in the same way the old blanket "MQTT v5.0" item was — worth
confirming an actual test need first.

## Topic aliases

**Problem**: `FakeBroker5` forwards `properties`/`user_properties`
unexamined (see [fake broker: v3.1.1 vs v5.0](03-fake-broker-v4-vs-v5.md.html)),
so a PUBLISH using `properties.topic_alias` instead of a full topic string
is passed straight to `_route_publish`'s topic-matching logic, which only
understands literal topic strings — it has no alias table and doesn't
resolve one back to the topic it stands for.

**Why it might matter**: testing a client that relies on topic aliases to
shrink repeated PUBLISHes to the same topic (a real v5 broker and client
negotiate aliases via `topic_alias_maximum` in CONNACK/CONNECT properties).

**Suggested approach**: per-connection alias table (`{ [alias_number] = topic }`),
populated the first time a connection sends a PUBLISH with both
`properties.topic_alias` and a real `topic`, then consulted (and the real
`topic` substituted in before routing) on any later PUBLISH that sends only
the alias number.

**Open questions**: does `_route_publish` also need to send aliased
PUBLISHes back out to subscribers (the broker-to-client direction has its
own, independently-negotiated alias table), or is resolving the
client-to-broker direction enough for the tests that would use this?

## Shared subscriptions

**Problem**: `FakeBroker5`'s `topic_matches` has no concept of the
`$share/<group>/<filter>` syntax MQTT v5.0 shared subscriptions use — a
SUBSCRIBE with a `$share/...` filter would be treated as a literal (and
unmatchable, since real PUBLISHes never start with `$share/`) topic filter
rather than being parsed into a group name and a real filter.

**Why it might matter**: testing load-balancing behaviour across multiple
consumers of the same queue-like subscription — a pattern more common in
server-side MQTT consumers than device clients, which is most of what this
library's existing tests target.

**Suggested approach**: parse `$share/<group>/<filter>` on SUBSCRIBE,
group connections sharing the same `(group, filter)` pair, and round-robin
(or pick any one) a matching connection per PUBLISH within a group instead
of delivering to every member the way an ordinary subscription does.

**Open questions**: what distribution policy is worth simulating — real
brokers aren't required to guarantee round-robin, so even "pick one
arbitrarily" might be enough for most tests; worth confirming what the
actual test need is before picking a policy to hardcode.

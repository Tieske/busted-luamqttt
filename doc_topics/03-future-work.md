# Future work

Optional backlog for `fake_broker` — not a roadmap, just things it
deliberately doesn't do today (see
[Fake vs. real broker](02-fake-vs-real-broker.md.html#Limitations)), written
up in enough detail that an agent or contributor picking one up later
doesn't have to re-derive the context first. Each item is self-contained:
read its own section, not the others, to start.

None of these are needed for the fake broker's one job — multi-client topic
routing — so none are planned unless a concrete test need shows up. If one
does, `real_broker` already covers it today (a real `eclipse-mosquitto`
speaks all of this); only reach for implementing it in the fake broker if
the slowness or container dependency of the real one actually becomes a
problem for that test.

## QoS 2

**Problem**: `fake_broker` only implements QoS 0 delivery semantics.
`_route_publish` (`src/busted-luamqttt/fake_broker.lua`) hardcodes
`qos = 0` on every delivered PUBLISH regardless of the subscriber's granted
QoS, and `_handle`'s PUBLISH branch only ever sends a PUBACK (QoS 1
acknowledgement) — never the PUBREC/PUBREL/PUBCOMP exchange QoS 2 requires.

**Why it might matter**: a test that needs to verify QoS-2-specific
behaviour in the code under test (e.g. exactly-once delivery guarantees,
duplicate suppression) can't exercise that against the fake broker today.

**Suggested approach**: QoS 2 is a 4-packet handshake per message
(PUBLISH → PUBREC → PUBREL → PUBCOMP) with message-id-keyed state on both
sides. The broker side needs to track, per connection, which packet ids are
mid-handshake and reject/ignore out-of-order PUBREL. `mqtt.protocol4`
already encodes/decodes PUBREC/PUBREL/PUBCOMP (it's bidirectional, see the
module's docstring), so no protocol work is needed — only the broker-side
state machine in `_handle`.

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
on `fake_broker` itself rather than per-connection. On CONNECT, look up
`packet.clean` (already parsed by `mqtt.protocol4`) — if false and a prior
session exists, restore its subscriptions and reply `sp = true`; otherwise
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

**Suggested approach**: a `retained` table on `fake_broker` keyed by exact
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

**Problem**: `packet.will` is fully parsed by `mqtt.protocol4` (topic,
payload, qos, retain) but `_handle`'s CONNECT branch never reads it or
stores it on the connection. No code path ever publishes it.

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
close. `fake_broker:disconnect()` (the test-control hook that simulates a
broker-initiated drop) is the other natural trigger point, since it's
already modelling an abnormal termination from the client's perspective.

**Open questions**: should a will set with `retain = true` also populate
retained-message storage (see above) when it fires? A real broker does
this; whether it matters here depends on whether retained-message support
ever gets built.

## Authentication checks

**Problem**: `packet.username`/`packet.password` are fully parsed by
`mqtt.protocol4` but `_handle`'s CONNECT branch ignores them — every
CONNECT is accepted with `rc = 0` regardless of credentials.

**Why it might matter**: testing that the code under test correctly
handles a broker *rejecting* a connection (`rc = 4`/`5`, "bad username or
password" / "not authorized") — for example a client's retry/backoff logic
after an auth failure, which a trivially-always-accepting fake broker can
never provoke.

**Suggested approach**: add an optional `credentials` table to
`fake_broker.new(opts)` (e.g. `{ [username] = password }`); if provided,
CONNECT checks `packet.username`/`packet.password` against it and replies
CONNACK with `rc = 4` (and closes the connection, per spec — a rejected
CONNECT is always followed by the broker closing the connection) rather
than `rc = 0` on a mismatch. If no `credentials` table is given, keep
today's behaviour (accept everyone) so this stays opt-in and doesn't break
any existing test.

**Open questions**: none significant — this is a small, additive change
with a clear existing precedent (`_handle`'s CONNACK already supports
arbitrary `rc` values; nothing elsewhere assumes `rc == 0`).

## MQTT v5.0

**Problem**: `fake_broker` only speaks MQTT v3.1.1 — it uses
`mqtt.protocol4` directly (not `mqtt.protocol5`), and v5-only concepts
(reason codes beyond v3.1.1's, user properties, topic aliases, session
expiry intervals, shared subscriptions, etc.) have no representation
anywhere in `_handle`.

**Why it might matter**: only if a downstream project actually needs to
test v5-specific client behaviour — nothing in the Homie 5 ecosystem plan
currently requires v5.

**Suggested approach**: this is the largest item on this list by far, not
a small addition to the existing module. luamqtt's `mqtt.protocol5` is a
separate codec module with its own packet shapes (e.g. CONNACK/SUBACK
carry a properties structure v3.1.1 doesn't have at all), so `_handle`
would need either a parallel v5 code path or a protocol-version parameter
threaded through broker construction, not just new branches in the
existing v3.1.1-shaped logic. Worth treating as "would this be a new
sibling module (`fake_broker5`?) rather than a mode of this one" as the
first design question, before writing any code.

**Open questions**: is this in scope for `busted-luamqttt` at all, given
its stated goal is testing the Homie 5 ecosystem's MQTT-driven code, none
of which currently targets v5? Worth confirming there's a real need before
starting — this is speculative in a way the other items on this list
aren't.

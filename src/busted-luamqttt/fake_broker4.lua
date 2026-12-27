--- In-process, network-free fake MQTT v3.1.1 broker.
--
-- Drives multi-client pub/sub tests — does client B receive what client A
-- published, does a wildcard subscription match, does unsubscribing stop
-- delivery — with no real broker, no network, and no hand-scripted byte
-- sequences per test. It implements just enough real MQTT v3.1.1 broker
-- behaviour at the wire/byte level, encoding/decoding packets through
-- `mqtt.protocol4` (luamqtt's own real codec), so a test using it still
-- exercises that code path. QoS 2, persistent sessions, retained messages,
-- the `will` message, and authentication are deliberately not implemented —
-- see [fake vs. real broker](../topics/02-fake-vs-real-broker.md.html) for
-- how it works and its full limitations.
--
-- For an MQTT v5.0 client, use `fake_broker5` instead — see
-- [fake broker: v3.1.1 vs v5.0](../topics/03-fake-broker-v4-vs-v5.md.html).
--
-- @copyright Copyright (c) 2026-2026 Thijs Schreijer
-- @author Thijs Schreijer
-- @license MIT, see `LICENSE.md`.

local copas = require "copas"

local protocol4 = require "mqtt.protocol4"
local packet_type = require("mqtt.protocol").packet_type
local make_packet = protocol4.make_packet
local parse_packet = protocol4.parse_packet
local compile_topic_pattern = require("mqtt").compile_topic_pattern

local str_sub = string.sub
local tbl_remove = table.remove



--- Initialize the module table
local FakeBroker4 = {}
FakeBroker4.__index = FakeBroker4



-- How long `receive()` pauses the calling coroutine before reporting "idle"
-- when nothing is queued yet for that connection. Mirrors the small wait a
-- real blocking-with-timeout socket read would impose. Without this, the
-- real `mqtt.loop.copas` driver — which inserts no pause of its own after an
-- idle `step()` — would spin this one coroutine with no yield at all,
-- starving every other coroutine in the scheduler.
local IDLE_PAUSE = 0.01



--- Build a `read_func(size)` (see `mqtt.protocol4.parse_packet`) over an
-- already fully-received byte string. Safe to use directly (no yielding
-- involved) because the fake connector's `send()` always hands over one
-- complete, already-encoded packet at a time — same as every real connector.
-- @local
local function string_reader(data)
  local pos = 1
  return function(size)
    if pos + size - 1 > #data then
      return false, "not enough data in fake packet"
    end
    local chunk = str_sub(data, pos, pos + size - 1)
    pos = pos + size
    return chunk
  end
end



--- Check whether subscription `filter` (may contain `+`/`#` wildcards)
-- matches a concrete published `topic`. Reuses luamqtt's own
-- `mqtt.compile_topic_pattern` to compile the filter into a Lua pattern, so
-- wildcard semantics stay identical to what a real luamqtt client expects.
-- DOC: MQTT v3.1.1 4.7 Topic Names and Topic Filters.
-- @local
local function topic_matches(filter, topic)
  -- DOC 4.7.2: a wildcard in the first position must not match a topic that
  -- starts with '$' (reserved for broker-internal topics, e.g. "$SYS/") --
  -- not enforced by compile_topic_pattern, which is a client-side helper
  -- with no notion of broker-reserved topics.
  local first_segment = filter:match("^[^/]*")
  if (first_segment == "#" or first_segment == "+") and topic:sub(1, 1) == "$" then
    return false
  end

  local pattern = compile_topic_pattern(filter)
  if not pattern then
    return false -- invalid filter syntax can never match
  end
  return topic:match(pattern) ~= nil
end



--- Create a new fake broker.
-- @treturn FakeBroker4
-- @usage
--   local FakeBroker4 = require("busted-luamqttt.fake_broker4")
--   local broker = FakeBroker4.new()
function FakeBroker4.new()
  return setmetatable({
    connections = {}, -- set of connections that completed CONNECT: conn -> true
  }, FakeBroker4)
end



--- Stop the broker: forcibly disconnects every currently connected client.
-- Mainly useful for test teardown. Safe to call on an already-stopped broker.
function FakeBroker4:stop()
  for conn in pairs(self.connections) do
    conn:_close(nil)
  end
end



--- Find the connection a given client id is currently connected with.
-- For specs that need to inspect connection-level state (e.g.
-- `conn.subscriptions`) without reaching into `broker.connections`
-- directly, which stays free to change.
-- @tparam string client_id the `id` the client connected with
-- @treturn table|nil the connection object, or `nil` if no client with
-- that id is currently connected
function FakeBroker4:find_connection(client_id)
  for conn in pairs(self.connections) do
    if conn.client_id == client_id then
      return conn
    end
  end
  return nil
end



--- Test-control hook: simulate the broker dropping one specific client's
-- connection (e.g. to test reconnect behaviour), identified by the MQTT
-- client id it connected with. The client's next `receive()` call reports
-- its connection as closed, exactly as on a real broker-initiated drop.
-- @tparam string client_id the `id` the client connected with
-- @treturn boolean true if a matching, still-connected client was found and
-- disconnected; false if none was
function FakeBroker4:disconnect(client_id)
  local conn = self:find_connection(client_id)
  if not conn then
    return false
  end
  conn:_close(nil)
  return true
end



--- Encode `args` (see `mqtt.protocol4.make_packet`) and queue the resulting
-- bytes for `conn` to read via its `receive()`.
-- @local
function FakeBroker4:_deliver(conn, args)
  conn:_enqueue(tostring(make_packet(args)))
end



--- Route an incoming PUBLISH to every connection with a matching
-- subscription, including the publisher itself if it subscribed to a
-- matching topic — same as a real broker would.
-- @local
function FakeBroker4:_route_publish(packet)
  for conn in pairs(self.connections) do
    for _, filter in ipairs(conn.subscriptions) do
      if topic_matches(filter, packet.topic) then
        self:_deliver(conn, {
          type = packet_type.PUBLISH,
          topic = packet.topic,
          payload = packet.payload,
          -- DOC 3.3.5: delivered at QoS 0 regardless of the subscription's
          -- granted QoS; QoS 1/2 fan-out semantics are out of scope here.
          qos = 0,
          retain = packet.retain,
        })
        break -- one matching subscription is enough; don't double-deliver
      end
    end
  end
end



--- Handle one fully-received packet (`data`: raw bytes) sent by `conn`.
-- @local
function FakeBroker4:_handle(conn, data)
  local packet, err = parse_packet(string_reader(data))
  if not packet then
    conn:_close("malformed packet received: " .. tostring(err))
    return
  end

  if packet.type == packet_type.CONNECT then
    conn.client_id = packet.id
    self.connections[conn] = true
    self:_deliver(conn, { type = packet_type.CONNACK, sp = false, rc = 0 })

  elseif packet.type == packet_type.SUBSCRIBE then
    local rc = {}
    for i, sub in ipairs(packet.subscriptions) do
      conn.subscriptions[#conn.subscriptions + 1] = sub.topic
      rc[i] = sub.qos
    end
    self:_deliver(conn, { type = packet_type.SUBACK, packet_id = packet.packet_id, rc = rc })

  elseif packet.type == packet_type.UNSUBSCRIBE then
    for _, filter in ipairs(packet.subscriptions) do
      for i = #conn.subscriptions, 1, -1 do
        if conn.subscriptions[i] == filter then
          tbl_remove(conn.subscriptions, i)
        end
      end
    end
    self:_deliver(conn, { type = packet_type.UNSUBACK, packet_id = packet.packet_id })

  elseif packet.type == packet_type.PUBLISH then
    self:_route_publish(packet)
    if packet.qos and packet.qos > 0 then
      self:_deliver(conn, { type = packet_type.PUBACK, packet_id = packet.packet_id })
    end

  elseif packet.type == packet_type.PUBACK then
    -- QoS 1 acknowledgment of a broker-sent PUBLISH; the fake broker doesn't
    -- retry unacknowledged deliveries, so there is nothing to react to here,
    -- beyond recording it for any test that wants to assert on it.
    conn.last_puback_id = packet.packet_id

  elseif packet.type == packet_type.PINGREQ then
    self:_deliver(conn, { type = packet_type.PINGRESP })

  elseif packet.type == packet_type.DISCONNECT then
    conn:_close(nil) -- graceful, client-initiated

  else
    conn:_close("unsupported packet type received: " .. tostring(packet.type))
  end
end



--- Create a connector prototype bound to this broker, to use as the
-- `connector` option when constructing an `mqtt.client`. Any number of
-- clients built with the same returned prototype land on this one broker
-- instance, which is what makes multi-client pub/sub scenarios testable.
-- @treturn table a connector prototype; see `mqtt.connector` for the
-- interface it implements.
-- @usage
--   local FakeBroker4 = require("busted-luamqttt.fake_broker4")
--   local broker = FakeBroker4.new()
--   local client_a = mqtt.client{ id = "A", uri = "fake", connector = broker:connector() }
--   local client_b = mqtt.client{ id = "B", uri = "fake", connector = broker:connector() }
function FakeBroker4:connector()
  local broker = self
  local connector = {}
  connector.__index = connector

  connector.signal_closed = "fake_broker4: connection closed"
  connector.signal_idle = "fake_broker4: idle"

  -- there is nothing to validate for an in-process broker
  function connector:validate() end


  function connector:connect()
    self.subscriptions = {}
    self.outbox = {}      -- queue of pending outgoing (broker -> client) packets, as strings
    self.outbox_head = 1  -- index of the next item `receive()` will dequeue
    self.outbox_tail = 0  -- index of the last item `_enqueue()` wrote
    self.read_buffer = "" -- bytes drained from `outbox`'s front, not yet consumed by `receive()`
    self.closed = false
    self._close_reason = nil
    return true
  end


  function connector:shutdown()
    self:_close(nil)
  end


  function connector:send(data)
    if self.closed then
      return false, "connection already closed"
    end
    broker:_handle(self, data)
    return true
  end


  function connector:receive(size)
    while #self.read_buffer < size do
      if self.closed then
        return false, self._close_reason or self.signal_closed
      end
      local queued = self.outbox[self.outbox_head]
      if not queued then
        -- nothing queued yet; yield briefly rather than spinning this
        -- coroutine with no pause at all (see IDLE_PAUSE above)
        copas.pause(IDLE_PAUSE)
        return false, self.signal_idle
      end
      self.outbox[self.outbox_head] = nil
      self.outbox_head = self.outbox_head + 1
      self.read_buffer = self.read_buffer .. queued
    end
    local chunk = str_sub(self.read_buffer, 1, size)
    self.read_buffer = str_sub(self.read_buffer, size + 1)
    return chunk
  end


  -- no-op: this connector has no socket-level read timeout to reset
  function connector:buffer_clear() end


  -- internal: queue already-encoded bytes for this connection's `receive()`.
  -- Uses an explicit tail counter rather than `#self.outbox`: once `receive()`
  -- has nilled out consumed entries at the front, the table has a hole, and
  -- Lua's `#` operator is undefined (not "0", not "the real length") on a
  -- table like that.
  function connector:_enqueue(data)
    self.outbox_tail = self.outbox_tail + 1
    self.outbox[self.outbox_tail] = data
  end


  -- internal: mark closed. `reason == nil` means a graceful, client-initiated
  -- DISCONNECT (or an explicit shutdown), so the next `receive()` reports
  -- `signal_closed` with no error text attached — matching a real connector
  -- on a clean shutdown.
  function connector:_close(reason)
    if self.closed then
      return
    end
    self.closed = true
    self._close_reason = reason
    broker.connections[self] = nil
  end

  return connector
end



return FakeBroker4

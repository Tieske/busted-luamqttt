--- Pub/sub assertion helper built on a connected `mqtt.client`.
--
-- Wraps an already-connected client to record every message it receives, in
-- arrival order, so a spec can subscribe, wait for a specific message, and
-- assert on history/counts without hand-rolling `on("message")` collectors
-- and `bc.wait` flags for every single test.
--
-- @copyright Copyright (c) 2026-2026 Thijs Schreijer
-- @author Thijs Schreijer
-- @license MIT, see `LICENSE.md`.

local bc = require "busted-copas"



--- Initialize the module table
local Recorder = {}
Recorder.__index = Recorder



--- Create a new Recorder wrapping an already-connected `mqtt.client`.
-- Registers a `"message"` handler on `client` that records every message
-- received from this point on -- subscribe to a topic (through
-- `Recorder:subscribe`, or the client itself) to start receiving anything
-- in the first place.
-- @tparam table client an already-connected `mqtt.client` instance
-- @treturn Recorder
-- @usage
--   local client = mqtt.client{ id = "observer", connector = broker:connector() }
--   mqtt_loop.add(client)
--   bc.wait(function() return client.connection ~= nil end)
--   local rec = Recorder.new(client)
function Recorder.new(client)
  if type(client) ~= "table" or type(client.on) ~= "function" then
    error("expected client to be an mqtt.client, got " .. type(client), 2)
  end

  local self = setmetatable({
    client = client,
    _records = {}, -- array of { topic = ..., payload = ..., packet = ... }, oldest first
  }, Recorder)

  client:on("message", function(packet)
    self._records[#self._records + 1] = {
      topic = packet.topic,
      payload = packet.payload,
      packet = packet,
    }
  end)

  return self
end



--- Subscribe to `topic` and wait for the broker's acknowledgement.
-- @tparam string topic topic filter to subscribe to
-- @tparam[opt] table opts extra `mqtt.client:subscribe` options (e.g. `qos`)
-- -- `topic` and `callback` are set by this method, do not pass them
-- @tparam[opt] number timeout seconds to wait for the SUBACK, see `bc.wait`
-- @usage rec:subscribe("devices/+/state")
function Recorder:subscribe(topic, opts, timeout)
  if opts and (opts.topic ~= nil or opts.callback ~= nil) then
    error("opts.topic and opts.callback are set by Recorder:subscribe, do not pass them", 2)
  end

  local subscribe_opts = {}
  for k, v in pairs(opts or {}) do
    subscribe_opts[k] = v
  end
  subscribe_opts.topic = topic

  local acked = false
  subscribe_opts.callback = function() acked = true end

  local packet_id, err = self.client:subscribe(subscribe_opts)
  if not packet_id then
    error("failed to send SUBSCRIBE: " .. tostring(err), 2)
  end

  bc.wait(function() return acked end, timeout)
end



-- Finds the first recorded message matching `topic` and, if given, `payload`.
-- @local
function Recorder:_find(topic, payload)
  for _, record in ipairs(self._records) do
    if record.topic == topic and (payload == nil or record.payload == payload) then
      return record
    end
  end

  return nil
end



--- Wait until a message matching `topic` (and, if given, `payload`) has been
-- recorded, then return it.
-- @tparam string topic exact topic to match against (the topic a message
-- actually arrived on, not a wildcard filter)
-- @tparam[opt] string payload if given, also require an exact payload match
-- @tparam[opt] number timeout seconds to wait, see `bc.wait`
-- @treturn table the matching record: `{ topic = ..., payload = ..., packet = ... }`
-- @usage local msg = rec:wait_for("homie/5/dev1/$state", "ready")
function Recorder:wait_for(topic, payload, timeout)
  local found
  bc.wait(function()
    found = self:_find(topic, payload)
    return found ~= nil
  end, timeout)

  return found
end



--- Return every recorded message for `topic`, oldest first.
-- Returns full records, not bare payloads, so a nil payload (a zero-length
-- MQTT payload decodes as `nil`, not `""` -- normal for e.g. a cleared
-- retained topic) still occupies a slot instead of silently vanishing
-- (`t[#t+1] = nil` is a no-op in Lua, which is exactly the bug this shape
-- avoids).
-- @tparam string topic exact topic to filter on
-- @treturn table array of records (`{ topic = ..., payload = ..., packet = ... }`),
-- in arrival order
-- @usage
--   local states = rec:history("homie/5/dev1/$state")
--   assert.equals("init", states[1].payload)
--   assert.equals("ready", states[2].payload)
function Recorder:history(topic)
  local records = {}
  for _, record in ipairs(self._records) do
    if record.topic == topic then
      records[#records + 1] = record
    end
  end

  return records
end



--- Wait for the record at position `after + 1` on `topic`, regardless of
-- its payload (including a nil one). Use this to wait for "the next new
-- message", when you can't identify it by payload alone -- e.g. a topic
-- that already has a retained value, where the message you actually want
-- to assert on is whatever arrives *after* that one.
-- @tparam string topic exact topic to match against
-- @tparam[opt=0] number after position already seen; typically
-- `#rec:history(topic)` captured before triggering whatever publishes the
-- next message
-- @tparam[opt] number timeout seconds to wait, see `bc.wait`
-- @treturn table the record at position `after + 1`:
-- `{ topic = ..., payload = ..., packet = ... }`
-- @usage
--   local already_seen = #rec:history("devices/kitchen/state")
--   trigger_clear()
--   local cleared = rec:wait_for_next("devices/kitchen/state", already_seen)
--   assert.is_nil(cleared.payload)
function Recorder:wait_for_next(topic, after, timeout)
  after = after or 0

  local history
  bc.wait(function()
    history = self:history(topic)
    return #history > after
  end, timeout)

  return history[after + 1]
end



--- Count how many recorded messages match `topic` and, if given, `payload`.
-- @tparam string topic exact topic to filter on
-- @tparam[opt] string payload if given, also require an exact payload match
-- @treturn number count of matching records
-- @usage assert.equals(2, rec:count("homie/5/dev1/$state", "init"))
function Recorder:count(topic, payload)
  local n = 0
  for _, record in ipairs(self._records) do
    if record.topic == topic and (payload == nil or record.payload == payload) then
      n = n + 1
    end
  end

  return n
end



return Recorder

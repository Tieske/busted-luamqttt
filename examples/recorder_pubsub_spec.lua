-- example test file, showing the `Recorder` and `connect` helpers against
-- the MQTT v3.1.1 fake broker
-- Run with: busted examples/recorder_pubsub_spec.lua
--
-- Compare this with `fake_broker4_pubsub_spec.lua`: the same scenario,
-- without these helpers, needs a hand-rolled `mqtt.client{...}` + loop +
-- connect-wait for every client, and a hand-rolled `on("subscribe")` flag
-- and `on("message")` collector for every topic a test cares about.
-- `connect` replaces the former, `Recorder` the latter -- and because
-- `Recorder` keeps every received message, not just the latest one, it
-- makes ordered and counted assertions easy too.

local bc = require "busted-copas"
local FakeBroker4 = require "busted-luamqttt.fake_broker4"
local Recorder = require "busted-luamqttt.recorder"
local connect = require "busted-luamqttt.connect"


describe("a device publishing its state, observed through a Recorder", function()

  -- Code at this level (inside `describe`, outside `before_each`/`it`) runs once
  -- when the file is loaded, not per test. Resources therefore belong in
  -- `before_each`, so every test starts from a clean broker.
  local broker


  before_each(function()
    broker = FakeBroker4.new()
  end)


  after_each(function()
    broker:stop()
  end)



  it("is delivered to a subscriber on a matching topic", bc.timeout(2, function()
    -- `connect` creates the client, adds it to the loop, and waits for the
    -- CONNACK -- subscribing (or publishing) before that fails silently.
    local device = connect(broker, "kitchen-sensor")
    local dashboard = connect(broker, "dashboard")
    -- Register cleanup right after acquiring each client, so it still runs
    -- if a later assertion in this test fails.
    finally(function()
      device:shutdown()
      dashboard:shutdown()
    end)

    -- `Recorder` wraps the already-connected `dashboard` client. From here
    -- on, every message `dashboard` receives is kept, in arrival order --
    -- no manual `on("message")` collector needed.
    local rec = Recorder.new(dashboard)

    -- `rec:subscribe` sends the SUBSCRIBE and waits for the broker's SUBACK
    -- itself, replacing the `on("subscribe")` flag + `bc.wait` pair.
    rec:subscribe("devices/+/state")

    device:publish{ topic = "devices/kitchen/state", payload = "on" }

    -- `rec:wait_for` waits for a message on an exact topic (and, if given,
    -- an exact payload), then returns the matching record.
    local msg = rec:wait_for("devices/kitchen/state")
    assert.equals("on", msg.payload)
  end))



  it("keeps every message, in order, for assertions beyond 'the latest one'",
     bc.timeout(2, function()
    local device = connect(broker, "kitchen-sensor")
    local dashboard = connect(broker, "dashboard")
    finally(function()
      device:shutdown()
      dashboard:shutdown()
    end)

    local rec = Recorder.new(dashboard)
    rec:subscribe("devices/kitchen/state")

    device:publish{ topic = "devices/kitchen/state", payload = "off" }
    device:publish{ topic = "devices/kitchen/state", payload = "on" }
    device:publish{ topic = "devices/kitchen/state", payload = "on" }
    -- Delivery order is preserved per connection, so waiting for the last
    -- payload published guarantees the earlier ones already arrived too.
    rec:wait_for("devices/kitchen/state", "on")

    -- `history` returns every *record* seen on a topic, oldest first --
    -- useful for asserting a sequence, e.g. a `$state` lifecycle.
    local history = rec:history("devices/kitchen/state")
    assert.equals(3, #history)
    assert.equals("off", history[1].payload)
    assert.equals("on", history[2].payload)
    assert.equals("on", history[3].payload)

    -- `count` answers "how many", optionally narrowed to a specific payload.
    assert.equals(3, rec:count("devices/kitchen/state"))
    assert.equals(2, rec:count("devices/kitchen/state", "on"))
    assert.equals(1, rec:count("devices/kitchen/state", "off"))
  end))



  it("waits for the next message after a retained value, even with a nil payload",
     bc.timeout(2, function()
    local device = connect(broker, "kitchen-sensor")
    local dashboard = connect(broker, "dashboard")
    finally(function()
      device:shutdown()
      dashboard:shutdown()
    end)

    local rec = Recorder.new(dashboard)
    rec:subscribe("devices/kitchen/state")

    -- A topic that already has a value (e.g. a retained state) when the
    -- test cares about whatever arrives *after* it -- here, a cleared
    -- state, published with no payload at all. A zero-length MQTT payload
    -- decodes as a Lua `nil`, not `""`, so it can't be matched by value
    -- through `wait_for`: there's no way to tell "payload omitted, match
    -- anything" apart from "payload is nil, match only that".
    device:publish{ topic = "devices/kitchen/state", payload = "on" }
    rec:wait_for("devices/kitchen/state", "on")
    local already_seen = #rec:history("devices/kitchen/state")

    device:publish{ topic = "devices/kitchen/state" } -- cleared: no payload

    -- `wait_for_next` waits positionally instead: "the record right after
    -- the one(s) I've already seen", regardless of its payload.
    local cleared = rec:wait_for_next("devices/kitchen/state", already_seen)
    assert.is_nil(cleared.payload)
  end))

end)

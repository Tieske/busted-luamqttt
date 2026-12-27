-- example test file, showing the `force_reconnect` helper against the
-- MQTT v3.1.1 fake broker
-- Run with: busted examples/force_reconnect_spec.lua
--
-- luamqtt's own reconnect backoff defaults to 30s -- far too slow to wait
-- out in a test. `force_reconnect` drops the connection and clears that
-- backoff, so the client retries on its very next `step()` instead.

local bc = require "busted-copas"
local FakeBroker4 = require "busted-luamqttt.fake_broker4"
local Recorder = require "busted-luamqttt.recorder"
local connect = require "busted-luamqttt.connect"
local force_reconnect = require "busted-luamqttt.force_reconnect"


describe("a client recovering from a dropped connection", function()

  local broker


  before_each(function()
    broker = FakeBroker4.new()
  end)


  after_each(function()
    broker:stop()
  end)



  it("reconnects and keeps receiving messages, without waiting out the real backoff",
     bc.timeout(2, function()
    local device = connect(broker, "kitchen-sensor")
    -- `opts.reconnect` is required: without it, luamqtt won't attempt to
    -- reconnect at all once it has connected once before.
    local dashboard = connect(broker, "dashboard", { reconnect = true })

    local rec = Recorder.new(dashboard)
    rec:subscribe("devices/kitchen/state")

    device:publish{ topic = "devices/kitchen/state", payload = "on" }
    rec:wait_for("devices/kitchen/state", "on")

    force_reconnect(dashboard)
    bc.wait(function() return dashboard.connection ~= nil end)

    -- Subscriptions don't survive a reconnect against the fake broker (see
    -- doc_topics/04-future-work.md) -- re-subscribe, same as a real client
    -- would need to after a drop.
    rec:subscribe("devices/kitchen/state")

    device:publish{ topic = "devices/kitchen/state", payload = "off" }
    local msg = rec:wait_for_next("devices/kitchen/state", 1)
    assert.equals("off", msg.payload)
  end))

end)

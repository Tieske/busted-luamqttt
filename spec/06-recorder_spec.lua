local mqtt = require "mqtt"
local mqtt_loop = require "mqtt.loop"
local bc = require "busted-copas"
local FakeBroker4 = require "busted-luamqttt.fake_broker4"
local Recorder = require "busted-luamqttt.recorder"


describe("Recorder", function()

  local broker


  -- Creates a client and waits for it to finish connecting before returning
  -- it, matching the pattern used throughout this test suite.
  local function new_client(id)
    local client = mqtt.client{
      id = id, uri = "fake-broker", clean = true, connector = broker:connector(),
    }
    local connected = false
    client:on("connect", function() connected = true end)
    mqtt_loop.add(client)
    bc.wait(function() return connected end)
    return client
  end


  before_each(function()
    broker = FakeBroker4.new()
  end)


  after_each(function()
    broker:stop()
  end)



  describe("Recorder.new()", function()

    it("rejects a non-client argument", function()
      assert.has_error(function() Recorder.new("not a client") end)
      assert.has_error(function() Recorder.new(nil) end)
    end)


    it("records a message published after it was created", bc.timeout(2, function()
      local publisher = new_client("publisher")
      local subscriber = new_client("subscriber")
      local rec = Recorder.new(subscriber)
      rec:subscribe("devices/kitchen/state")

      publisher:publish{ topic = "devices/kitchen/state", payload = "on" }

      local msg = rec:wait_for("devices/kitchen/state")
      assert.equals("on", msg.payload)
    end))

  end)



  describe(":subscribe()", function()

    it("subscribes and waits for the broker's acknowledgement", bc.timeout(2, function()
      local subscriber = new_client("subscriber")
      local rec = Recorder.new(subscriber)

      assert.has_no.error(function() rec:subscribe("devices/kitchen/state") end)
    end))


    it("rejects opts.topic", bc.timeout(2, function()
      local subscriber = new_client("subscriber")
      local rec = Recorder.new(subscriber)

      assert.has_error(function()
        rec:subscribe("devices/kitchen/state", { topic = "devices/kitchen/state" })
      end)
    end))


    it("rejects opts.callback", bc.timeout(2, function()
      local subscriber = new_client("subscriber")
      local rec = Recorder.new(subscriber)

      assert.has_error(function()
        rec:subscribe("devices/kitchen/state", { callback = function() end })
      end)
    end))


    it("passes through extra subscribe options such as qos", bc.timeout(2, function()
      local subscriber = new_client("subscriber")
      local rec = Recorder.new(subscriber)

      assert.has_no.error(function() rec:subscribe("devices/kitchen/state", { qos = 1 }) end)
    end))


    it("raises an error if the client isn't connected", function()
      local client = mqtt.client{
        id = "subscriber", uri = "fake-broker", clean = true, connector = broker:connector(),
      }
      local rec = Recorder.new(client)

      assert.has_error(function() rec:subscribe("devices/kitchen/state") end)
    end)

  end)



  describe(":wait_for()", function()

    it("waits for a message matching the topic only", bc.timeout(2, function()
      local publisher = new_client("publisher")
      local subscriber = new_client("subscriber")
      local rec = Recorder.new(subscriber)
      rec:subscribe("devices/kitchen/state")

      publisher:publish{ topic = "devices/kitchen/state", payload = "on" }

      local msg = rec:wait_for("devices/kitchen/state")
      assert.equals("devices/kitchen/state", msg.topic)
      assert.equals("on", msg.payload)
    end))


    it("waits for a message matching topic and payload", bc.timeout(2, function()
      local publisher = new_client("publisher")
      local subscriber = new_client("subscriber")
      local rec = Recorder.new(subscriber)
      rec:subscribe("devices/kitchen/state")

      publisher:publish{ topic = "devices/kitchen/state", payload = "off" }
      publisher:publish{ topic = "devices/kitchen/state", payload = "on" }

      local msg = rec:wait_for("devices/kitchen/state", "on")
      assert.equals("on", msg.payload)
    end))


    it("returns the full record, including the raw packet", bc.timeout(2, function()
      local publisher = new_client("publisher")
      local subscriber = new_client("subscriber")
      local rec = Recorder.new(subscriber)
      rec:subscribe("devices/kitchen/state")

      publisher:publish{ topic = "devices/kitchen/state", payload = "on" }

      local msg = rec:wait_for("devices/kitchen/state")
      assert.is_table(msg.packet)
      assert.equals("devices/kitchen/state", msg.packet.topic)
    end))


    it("times out if no matching message arrives", bc.timeout(2, function()
      local subscriber = new_client("subscriber")
      local rec = Recorder.new(subscriber)
      rec:subscribe("devices/kitchen/state")

      assert.has_error(function() rec:wait_for("devices/kitchen/state", nil, 0.2) end)
    end))

  end)



  describe(":history()", function()

    it("returns records for a topic in arrival order", bc.timeout(2, function()
      local publisher = new_client("publisher")
      local subscriber = new_client("subscriber")
      local rec = Recorder.new(subscriber)
      rec:subscribe("devices/kitchen/state")

      publisher:publish{ topic = "devices/kitchen/state", payload = "init" }
      publisher:publish{ topic = "devices/kitchen/state", payload = "ready" }
      rec:wait_for("devices/kitchen/state", "ready")

      local history = rec:history("devices/kitchen/state")
      assert.equals(2, #history)
      assert.equals("init", history[1].payload)
      assert.equals("ready", history[2].payload)
    end))


    it("returns an empty table for a topic with no recorded messages", bc.timeout(2, function()
      local subscriber = new_client("subscriber")
      local rec = Recorder.new(subscriber)

      assert.same({}, rec:history("devices/kitchen/state"))
    end))


    it("keeps a nil-payload message's slot instead of dropping it (regression)",
       bc.timeout(2, function()
      local publisher = new_client("publisher")
      local subscriber = new_client("subscriber")
      local rec = Recorder.new(subscriber)
      rec:subscribe("devices/kitchen/state")

      -- an empty payload is encoded as zero bytes on the wire, which
      -- luamqtt decodes back as a Lua `nil`, not `""` -- normal for e.g. a
      -- cleared retained topic
      publisher:publish{ topic = "devices/kitchen/state", payload = "on" }
      publisher:publish{ topic = "devices/kitchen/state" }
      publisher:publish{ topic = "devices/kitchen/state", payload = "off" }
      rec:wait_for("devices/kitchen/state", "off")

      local history = rec:history("devices/kitchen/state")
      assert.equals(3, #history)
      assert.equals("on", history[1].payload)
      assert.is_nil(history[2].payload)
      assert.equals("off", history[3].payload)
    end))

  end)



  describe(":wait_for_next()", function()

    it("returns the first record when 'after' is omitted", bc.timeout(2, function()
      local publisher = new_client("publisher")
      local subscriber = new_client("subscriber")
      local rec = Recorder.new(subscriber)
      rec:subscribe("devices/kitchen/state")

      publisher:publish{ topic = "devices/kitchen/state", payload = "on" }

      local msg = rec:wait_for_next("devices/kitchen/state")
      assert.equals("on", msg.payload)
    end))


    it("returns the record after a given position, regardless of payload",
       bc.timeout(2, function()
      local publisher = new_client("publisher")
      local subscriber = new_client("subscriber")
      local rec = Recorder.new(subscriber)
      rec:subscribe("devices/kitchen/state")

      -- simulates a topic that already has a retained value: the message
      -- actually being waited for is whatever arrives *after* it, which
      -- can't be identified by payload alone when it's a nil-payload clear
      publisher:publish{ topic = "devices/kitchen/state", payload = "on" }
      rec:wait_for("devices/kitchen/state", "on")
      local already_seen = #rec:history("devices/kitchen/state")

      publisher:publish{ topic = "devices/kitchen/state" }

      local cleared = rec:wait_for_next("devices/kitchen/state", already_seen)
      assert.is_nil(cleared.payload)
    end))


    it("times out if no message past 'after' arrives", bc.timeout(2, function()
      local publisher = new_client("publisher")
      local subscriber = new_client("subscriber")
      local rec = Recorder.new(subscriber)
      rec:subscribe("devices/kitchen/state")

      publisher:publish{ topic = "devices/kitchen/state", payload = "on" }
      rec:wait_for("devices/kitchen/state", "on")

      assert.has_error(function()
        rec:wait_for_next("devices/kitchen/state", 1, 0.2)
      end)
    end))

  end)



  describe(":count()", function()

    it("counts messages matching the topic only", bc.timeout(2, function()
      local publisher = new_client("publisher")
      local subscriber = new_client("subscriber")
      local rec = Recorder.new(subscriber)
      rec:subscribe("devices/kitchen/state")

      publisher:publish{ topic = "devices/kitchen/state", payload = "off" }
      publisher:publish{ topic = "devices/kitchen/state", payload = "on" }
      rec:wait_for("devices/kitchen/state", "on")

      assert.equals(2, rec:count("devices/kitchen/state"))
    end))


    it("counts messages matching topic and payload", bc.timeout(2, function()
      local publisher = new_client("publisher")
      local subscriber = new_client("subscriber")
      local rec = Recorder.new(subscriber)
      rec:subscribe("devices/kitchen/state")

      publisher:publish{ topic = "devices/kitchen/state", payload = "on" }
      publisher:publish{ topic = "devices/kitchen/state", payload = "on" }
      publisher:publish{ topic = "devices/kitchen/state", payload = "off" }
      rec:wait_for("devices/kitchen/state", "off")

      assert.equals(2, rec:count("devices/kitchen/state", "on"))
    end))


    it("returns 0 for a topic with no recorded messages", bc.timeout(2, function()
      local subscriber = new_client("subscriber")
      local rec = Recorder.new(subscriber)

      assert.equals(0, rec:count("devices/kitchen/state"))
    end))

  end)

end)

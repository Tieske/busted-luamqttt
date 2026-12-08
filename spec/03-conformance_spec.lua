local copas = require "copas"
local mqtt = require "mqtt"
local mqtt_loop = require "mqtt.loop"
local bc = require "busted-copas"
local FakeBroker4 = require "busted-luamqttt.fake_broker4"
local RealBroker = require "busted-luamqttt.real_broker"


-- Each provider starts a broker and returns the `mqtt.client` options
-- needed to reach it. The scenarios below run against every provider in
-- this list, to prove the fake broker is faithful to a real one, not just
-- self-consistent with itself. See the busted-luamqttt sub-plan's
-- "conformance tier".
local providers = {

  {
    name = "fake broker",
    start = function()
      local broker = FakeBroker4.new()
      return broker, function(id)
        return { id = id, uri = "fake-broker", clean = true, connector = broker:connector() }
      end
    end,
    stop = function(broker) broker:stop() end,
  },

  {
    name = "real broker (docker/podman)",
    start = function()
      -- RealBroker.new() itself errors out if neither docker nor podman is
      -- on PATH, so it needs the same pcall as start() does.
      local new_ok, broker = pcall(RealBroker.new)
      if not new_ok then
        return nil, nil, broker -- `broker` is the error message in this branch
      end
      local ok, info = pcall(broker.start, broker)
      if not ok then
        return nil, nil, info -- `info` is the error message in this branch
      end
      return broker, function(id)
        return { id = id, uri = info.uri, clean = true }
      end
    end,
    stop = function(broker) broker:stop() end,
  },

}


for _, provider in ipairs(providers) do

  describe("conformance: " .. provider.name, function()

    local broker, client_opts, start_err


    before_each(function()
      broker, client_opts, start_err = provider.start()
    end)


    after_each(function()
      if broker then
        provider.stop(broker)
      end
    end)



    -- Creates a client against whichever broker this provider started, and
    -- waits for it to finish connecting before returning it.
    local function new_client(id)
      local client = mqtt.client(client_opts(id))

      local connected = false
      client:on("connect", function() connected = true end)
      mqtt_loop.add(client)
      bc.wait(function() return connected end)

      return client
    end


    local function skip_if_unavailable()
      if not broker then
        pending("broker unavailable: " .. tostring(start_err))
        return true
      end
      return false
    end



    it("delivers a plain-topic publish to a matching subscriber", bc.timeout(5, function()
      if skip_if_unavailable() then return end

      local publisher = new_client("publisher")
      local subscriber = new_client("subscriber")
      local subscribed, received

      subscriber:on("subscribe", function() subscribed = true end)
      subscriber:on("message", function(packet) received = packet end)
      subscriber:subscribe{ topic = "devices/kitchen/state" }

      bc.wait(function() return subscribed end)
      publisher:publish{ topic = "devices/kitchen/state", payload = "on" }

      bc.wait(function() return received ~= nil end)
      assert.equals("devices/kitchen/state", received.topic)
      assert.equals("on", received.payload)
    end))


    it("does not deliver a publish on a non-matching topic", bc.timeout(5, function()
      if skip_if_unavailable() then return end

      local publisher = new_client("publisher")
      local subscriber = new_client("subscriber")
      local subscribed, received = false, false

      subscriber:on("subscribe", function() subscribed = true end)
      subscriber:on("message", function() received = true end)
      subscriber:subscribe{ topic = "devices/kitchen/state" }

      bc.wait(function() return subscribed end)
      publisher:publish{ topic = "devices/bedroom/state", payload = "on" }

      -- give the (non-)delivery a moment to (not) happen
      copas.pause(0.3)
      assert.is_false(received)
    end))


    it("matches a single-level '+' wildcard", bc.timeout(5, function()
      if skip_if_unavailable() then return end

      local publisher = new_client("publisher")
      local subscriber = new_client("subscriber")
      local subscribed, received

      subscriber:on("subscribe", function() subscribed = true end)
      subscriber:on("message", function(packet) received = packet end)
      subscriber:subscribe{ topic = "devices/+/state" }

      bc.wait(function() return subscribed end)
      publisher:publish{ topic = "devices/kitchen/state", payload = "on" }

      bc.wait(function() return received ~= nil end)
      assert.equals("devices/kitchen/state", received.topic)
    end))


    it("matches a multi-level '#' wildcard", bc.timeout(5, function()
      if skip_if_unavailable() then return end

      local publisher = new_client("publisher")
      local subscriber = new_client("subscriber")
      local subscribed, received

      subscriber:on("subscribe", function() subscribed = true end)
      subscriber:on("message", function(packet) received = packet end)
      subscriber:subscribe{ topic = "devices/#" }

      bc.wait(function() return subscribed end)
      publisher:publish{ topic = "devices/kitchen/sensors/temperature", payload = "21.5" }

      bc.wait(function() return received ~= nil end)
      assert.equals("devices/kitchen/sensors/temperature", received.topic)
    end))


    it("delivers one publish to multiple matching subscribers", bc.timeout(5, function()
      if skip_if_unavailable() then return end

      local publisher = new_client("publisher")
      local subscriber_a = new_client("subscriber-a")
      local subscriber_b = new_client("subscriber-b")
      local subscribed_a, subscribed_b = false, false
      local received_a, received_b

      subscriber_a:on("subscribe", function() subscribed_a = true end)
      subscriber_a:on("message", function(packet) received_a = packet end)
      subscriber_a:subscribe{ topic = "devices/kitchen/state" }

      subscriber_b:on("subscribe", function() subscribed_b = true end)
      subscriber_b:on("message", function(packet) received_b = packet end)
      subscriber_b:subscribe{ topic = "devices/kitchen/state" }

      bc.wait(function() return subscribed_a and subscribed_b end)
      publisher:publish{ topic = "devices/kitchen/state", payload = "on" }

      bc.wait(function() return received_a ~= nil and received_b ~= nil end)
      assert.equals("on", received_a.payload)
      assert.equals("on", received_b.payload)
    end))

  end)

end

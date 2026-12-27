local copas = require "copas"
local mqtt = require "mqtt"
local mqtt_loop = require "mqtt.loop"
local bc = require "busted-copas"
local FakeBroker4 = require "busted-luamqttt.fake_broker4"


describe("fake_broker4", function()

  local broker


  -- Creates a client and waits for it to finish connecting before returning
  -- it, so tests never race the (asynchronous) CONNECT/CONNACK handshake --
  -- e.g. calling `:subscribe()` before `client.connection` exists just fails
  -- silently with "network connection is not opened".
  local function new_client(id, opts)
    opts = opts or {}
    opts.id = id
    opts.uri = opts.uri or "fake-broker"
    opts.clean = (opts.clean == nil) and true or opts.clean
    opts.connector = broker:connector()
    local client = mqtt.client(opts)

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



  describe("CONNECT/CONNACK", function()

    it("accepts a connecting client", bc.timeout(2, function()
      local client = new_client("client-a")

      assert.is_not_nil(client.connection)
      assert.equals(0, client.connection.connack.rc)
    end))

  end)



  describe("SUBSCRIBE/PUBLISH routing", function()

    it("delivers a publish to a matching plain-topic subscriber", bc.timeout(2, function()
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


    it("does not deliver a publish on a non-matching topic", bc.timeout(2, function()
      local publisher = new_client("publisher")
      local subscriber = new_client("subscriber")
      local subscribed, received = false, false

      subscriber:on("subscribe", function() subscribed = true end)
      subscriber:on("message", function() received = true end)
      subscriber:subscribe{ topic = "devices/kitchen/state" }

      bc.wait(function() return subscribed end)
      publisher:publish{ topic = "devices/bedroom/state", payload = "on" }

      -- give the (non-)delivery a moment to (not) happen
      copas.pause(0.2)
      assert.is_false(received)
    end))


    it("matches a single-level '+' wildcard", bc.timeout(2, function()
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


    it("matches a multi-level '#' wildcard", bc.timeout(2, function()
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


    it("does not match a leading wildcard against a '$'-prefixed topic", bc.timeout(2, function()
      local publisher = new_client("publisher")
      local subscriber = new_client("subscriber")
      local subscribed, received = false, false

      subscriber:on("subscribe", function() subscribed = true end)
      subscriber:on("message", function() received = true end)
      subscriber:subscribe{ topic = "#" }

      bc.wait(function() return subscribed end)
      publisher:publish{ topic = "$SYS/broker/uptime", payload = "123" }

      -- give the (non-)delivery a moment to (not) happen
      copas.pause(0.2)
      assert.is_false(received)
    end))


    it("delivers to the publisher itself when subscribed to a matching topic", bc.timeout(2,
    function()
      local client = new_client("client-a")
      local subscribed, received

      client:on("subscribe", function() subscribed = true end)
      client:on("message", function(packet) received = packet end)
      client:subscribe{ topic = "echo" }

      bc.wait(function() return subscribed end)
      client:publish{ topic = "echo", payload = "hello" }

      bc.wait(function() return received ~= nil end)
      assert.equals("hello", received.payload)
    end))


    it("stops delivery after unsubscribe", bc.timeout(2, function()
      local publisher = new_client("publisher")
      local subscriber = new_client("subscriber")
      local subscribed, unsubscribed, received = false, false, false

      subscriber:on("subscribe", function() subscribed = true end)
      subscriber:on("unsubscribe", function() unsubscribed = true end)
      subscriber:on("message", function() received = true end)
      subscriber:subscribe{ topic = "devices/kitchen/state" }

      bc.wait(function() return subscribed end)
      subscriber:unsubscribe{ topic = "devices/kitchen/state" }

      bc.wait(function() return unsubscribed end)
      publisher:publish{ topic = "devices/kitchen/state", payload = "on" }

      -- give the (non-)delivery a moment to (not) happen
      copas.pause(0.2)
      assert.is_false(received)
    end))

  end)



  describe("disconnect()", function()

    it("closes a specific client's connection", bc.timeout(2, function()
      local client = new_client("client-a")
      local closed = false

      client:on("close", function() closed = true end)

      assert.is_true(broker:disconnect("client-a"))

      bc.wait(function() return closed end)
    end))


    it("returns false for an unknown client id", bc.timeout(2, function()
      assert.is_false(broker:disconnect("no-such-client"))
    end))

  end)



  describe("find_connection()", function()

    it("returns the connection a client id is currently connected with", bc.timeout(2, function()
      local client = new_client("client-a")
      local subscribed = false
      client:on("subscribe", function() subscribed = true end)
      client:subscribe{ topic = "devices/kitchen/state" }
      bc.wait(function() return subscribed end)

      local conn = broker:find_connection("client-a")
      assert.is.table(conn)
      assert.equals("client-a", conn.client_id)
      assert.same({ "devices/kitchen/state" }, conn.subscriptions)
    end))


    it("returns nil for an unknown client id", function()
      assert.is_nil(broker:find_connection("no-such-client"))
    end)

  end)

end)

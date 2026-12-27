local bc = require "busted-copas"
local FakeBroker4 = require "busted-luamqttt.fake_broker4"
local connect = require "busted-luamqttt.connect"
local force_reconnect = require "busted-luamqttt.force_reconnect"


describe("force_reconnect()", function()

  local broker


  before_each(function()
    broker = FakeBroker4.new()
  end)


  after_each(function()
    broker:stop()
  end)



  it("drops the connection and reconnects well within luamqtt's real backoff delay",
     bc.timeout(2, function()
    local client = connect(broker, "observer", { reconnect = true })
    assert.is_not_nil(client.connection)

    force_reconnect(client)
    assert.is_nil(client.connection)

    bc.wait(function() return client.connection ~= nil end)
  end))


  it("passes the reason through to the close_connection call", bc.timeout(2, function()
    local client = connect(broker, "observer", { reconnect = true })

    local close_reason
    client:on("close", function(conn) close_reason = conn.close_reason end)

    force_reconnect(client, "simulated test disconnect")

    assert.equals("simulated test disconnect", close_reason)
  end))


  it("rejects a non-client argument", function()
    assert.has_error(function()
      force_reconnect(42)
    end)
  end)


  it("rejects a client that was created without opts.reconnect", function()
    local client = connect(broker, "observer")

    assert.has_error(function()
      force_reconnect(client)
    end)
  end)

end)

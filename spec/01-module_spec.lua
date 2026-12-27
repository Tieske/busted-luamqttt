describe("busted-luamqttt", function()

  it("loads the module", function()
    local mymod

    assert.has.no.error(function()
      mymod = require "busted-luamqttt"
    end)

    assert.is.table(mymod)
    assert.is.string(mymod._VERSION)
    assert.is.string(mymod._COPYRIGHT)
    assert.is.string(mymod._DESCRIPTION)
  end)


  it("exposes fake_broker4", function()
    local mymod = require "busted-luamqttt"

    assert.is.table(mymod.fake_broker4)
    assert.is_function(mymod.fake_broker4.new)
  end)


  it("exposes fake_broker5", function()
    local mymod = require "busted-luamqttt"

    assert.is.table(mymod.fake_broker5)
    assert.is_function(mymod.fake_broker5.new)
  end)


  it("exposes real_broker", function()
    local mymod = require "busted-luamqttt"

    assert.is.table(mymod.real_broker)
    assert.is_function(mymod.real_broker.new)
    assert.is_function(mymod.real_broker.start_if_available)
    assert.is_function(mymod.real_broker.unavailable_reason)
  end)


  it("exposes Recorder", function()
    local mymod = require "busted-luamqttt"

    assert.is.table(mymod.Recorder)
    assert.is_function(mymod.Recorder.new)
  end)


  it("exposes connect", function()
    local mymod = require "busted-luamqttt"

    assert.is_function(mymod.connect)
  end)


  it("exposes force_reconnect", function()
    local mymod = require "busted-luamqttt"

    assert.is_function(mymod.force_reconnect)
  end)

end)

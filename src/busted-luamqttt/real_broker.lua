--- Locally-managed, real MQTT broker, for tests that need one.
--
-- For any test that should run against a real broker rather than the fake
-- one — without hand-managing a broker container yourself in every test
-- suite that needs one. Starts/stops a plain `eclipse-mosquitto` container
-- via `docker` or `podman` (whichever is found on `PATH`), bound to an
-- ephemeral host port so parallel test runs don't collide. Returns a
-- connection `uri` only — no custom connector is involved, since talking to
-- a real local broker is exactly what luamqtt's own, unmodified connectors
-- (e.g. `mqtt.connector.copas`) already do.
--
-- It is minimal, not configurable: a fixed image, and a fixed bare config
-- (`listener 1883`, `allow_anonymous true`) with no way to pass TLS, auth,
-- or other mosquitto options. `spec/03-conformance_spec.lua` uses it to
-- check the fake broker's behaviour against a real one on a handful of
-- scenarios, but that's one use among others, not this module's only
-- purpose. See
-- [fake vs. real broker](../topics/02-fake-vs-real-broker.md.html) for the
-- macOS/Docker Desktop bind-mount gotcha this module works around.
--
-- @copyright Copyright (c) 2026-2026 Thijs Schreijer
-- @author Thijs Schreijer
-- @license MIT, see `LICENSE.md`.

local copas = require "copas"
local socket = require "socket"
local pl_utils = require "pl.utils"
local pl_dir = require "pl.dir"
local pl_path = require "pl.path"

local str_gsub = string.gsub



--- Initialize the module table
local RealBroker = {}
RealBroker.__index = RealBroker



local DEFAULT_IMAGE = "eclipse-mosquitto:2"



-- Find a container engine on PATH, preferring docker.
-- @local
local function detect_engine()
  for _, engine in ipairs({ "docker", "podman" }) do
    if os.execute(("command -v %s > /dev/null 2>&1"):format(engine)) then
      return engine
    end
  end
  error("neither 'docker' nor 'podman' found on PATH; the real broker " ..
        "needs one of them")
end



-- A path under $HOME, not under the system temp directory, to write the
-- generated mosquitto config to. On macOS, Docker Desktop/podman machine run
-- the engine inside a VM that by default only has the user's home directory
-- (and a few others) shared in via virtiofs/9p -- NOT the host's `/tmp` --
-- so a bind-mount of an `os.tmpname()` path fails there with something like
-- "statfs ...: no such file or directory". $HOME works on every platform
-- this runs on, including plain Linux Docker with no VM involved at all.
-- @local
local function tmp_conf_path()
  local home = assert(pl_path.expanduser("~"))
  local dir = home .. "/.cache/busted-luamqttt"
  assert(pl_dir.makepath(dir))
  -- os.tmpname() only to borrow a unique suffix; the file it creates (in the
  -- system temp dir) is unused and removed again immediately
  local tmp = os.tmpname()
  os.remove(tmp)
  return dir .. "/mosquitto-" .. tmp:match("[^/\\]+$") .. ".conf"
end



--- Create a new real-broker handle. Does not start anything yet.
-- @tparam[opt] table opts
-- @tparam[opt] string opts.engine `"docker"` or `"podman"`; auto-detected
-- (preferring docker) if not given
-- @tparam[opt="eclipse-mosquitto:2"] string opts.image broker image to run
-- @treturn RealBroker
function RealBroker.new(opts)
  opts = opts or {}
  return setmetatable({
    engine = opts.engine or detect_engine(),
    image = opts.image or DEFAULT_IMAGE,
  }, RealBroker)
end



-- Poll `host:port` with a copas-wrapped connect (yields instead of blocking
-- the whole scheduler) until it accepts connections, or `timeout` seconds
-- pass. `copas.pause` between attempts is just a retry backoff -- the
-- connect itself already yields to other coroutines while it waits.
-- @local
function RealBroker:_wait_ready(timeout)
  timeout = timeout or 5
  local deadline = copas.gettime() + timeout
  repeat
    local sock = copas.wrap(socket.tcp())
    sock:settimeout(0.2)
    local ok = sock:connect(self.host, self.port)
    sock:close()
    if ok then
      return
    end
    copas.pause(0.1)
  until copas.gettime() >= deadline
  error(("real broker did not become ready on %s:%d within %d seconds")
    :format(self.host, self.port, timeout))
end



--- Start the broker container.
-- @treturn table `{ uri = "host:port" }`, suitable as `mqtt.client`'s `uri`
-- option (together with luamqtt's normal, unmodified connector)
function RealBroker:start()
  assert(not self.container_id, "real_broker already started")

  local conf_path = tmp_conf_path()
  assert(pl_utils.writefile(conf_path, "listener 1883\nallow_anonymous true\n"))
  self.conf_path = conf_path

  local cmd = "%s run -d --rm -p 127.0.0.1::1883 -v %s:/mosquitto/config/mosquitto.conf %s"
  local ok, _, stdout, stderr = pl_utils.executeex(cmd:format(self.engine, conf_path, self.image))
  if not ok then
    os.remove(conf_path)
    self.conf_path = nil
    error("failed to start real broker container: " .. stdout .. stderr)
  end
  self.container_id = (str_gsub(stdout, "%s+$", ""))

  local port_ok, _, port_stdout, port_stderr =
    pl_utils.executeex(("%s port %s 1883/tcp"):format(self.engine, self.container_id))
  if not port_ok then
    self:stop()
    error("failed to read real broker container port: " .. port_stdout .. port_stderr)
  end
  local host, port = port_stdout:match("([%d%.]+):(%d+)")
  if not (host and port) then
    self:stop()
    error("could not parse container port mapping: " .. port_stdout)
  end
  self.host = host
  self.port = tonumber(port)

  self:_wait_ready()

  return { uri = self.host .. ":" .. self.port }
end



--- Stop the broker container and remove the generated config file. Safe to
-- call on an already-stopped (or never-started) real_broker.
function RealBroker:stop()
  if self.container_id then
    pl_utils.executeex(("%s stop %s"):format(self.engine, self.container_id))
    self.container_id = nil
  end
  if self.conf_path then
    os.remove(self.conf_path)
    self.conf_path = nil
  end
end



--- Create and start a real broker, tolerating unavailability.
-- `RealBroker.new` errors out if neither `docker` nor `podman` is on
-- `PATH`, and `:start()` can fail for its own reasons (engine not
-- running, image pull failure, ...) -- this wraps both in one call that
-- returns an error instead of raising one, for specs that should skip
-- gracefully rather than fail when no real broker is available. Pair
-- with `RealBroker.unavailable_reason` in each test.
--
-- Call this (and `:stop()`) from `before_each`/`after_each`, not directly
-- inside a test body wrapped by `busted-copas`'s `bc.timeout` -- the real
-- engine call this makes blocks (it shells out, it does not yield), and
-- doing that directly inside a `bc.timeout`-wrapped function has been
-- observed to corrupt copas's scheduler state on an otherwise passing
-- test (a `"duplicate payload"` error from `binaryheap.lua`, raised after
-- the test itself already reported success). Every use of this function
-- in this repo's own specs follows that rule.
-- @tparam[opt] table opts passed through to `RealBroker.new`
-- @treturn[1] RealBroker the started broker
-- @treturn[1] table `{ uri = "host:port" }`, see `RealBroker:start`
-- @treturn[2] nil
-- @treturn[2] nil
-- @treturn[2] string error message, if either step failed
-- @usage
--   local broker, info, start_err = RealBroker.start_if_available()
function RealBroker.start_if_available(opts)
  local new_ok, broker_or_err = pcall(RealBroker.new, opts)
  if not new_ok then
    return nil, nil, broker_or_err
  end

  local start_ok, info_or_err = pcall(broker_or_err.start, broker_or_err)
  if not start_ok then
    return nil, nil, info_or_err
  end

  return broker_or_err, info_or_err
end



--- Reason to mark the current test pending, or `nil` if `broker` is
-- available.
-- Centralizes the message, but still leaves calling `pending(...)` to the
-- caller: busted injects `pending` into each spec file's own environment,
-- not into required modules, so library code has no global `pending` to
-- call.
-- @tparam RealBroker|nil broker as returned by `start_if_available`
-- @tparam[opt] string err the error message `start_if_available` returned
-- alongside a nil broker
-- @treturn string|nil a pending-reason message if `broker` is falsy, `nil`
-- if it's available
-- @usage
--   local reason = RealBroker.unavailable_reason(broker, start_err)
--   if reason then pending(reason) return end
function RealBroker.unavailable_reason(broker, err)
  if broker then
    return nil
  end
  return "real broker unavailable: " .. tostring(err)
end



return RealBroker

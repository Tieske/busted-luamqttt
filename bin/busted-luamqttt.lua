#!/usr/bin/env lua

--- CLI application.
-- Description goes here.
-- @script busted-luamqttt
-- @usage
-- # start the application from a shell
-- busted-luamqttt --some --options=here

print("Welcome to the busted-luamqttt CLI, echoing arguments:")
for i, val in ipairs(arg) do
  print(i .. ":", val)
end

local package_name = "busted-luamqttt"
local package_version = "scm"
local rockspec_revision = "1"
local github_account_name = "Tieske"
local github_repo_name = "busted-luamqttt"


package = package_name
version = package_version.."-"..rockspec_revision

source = {
  url = "git+https://github.com/"..github_account_name.."/"..github_repo_name..".git",
  branch = (package_version == "scm") and "main" or nil,
  tag = (package_version ~= "scm") and package_version or nil,
}

description = {
  summary = "test tools for developing LuaMQTTT driven Lua applications",
  detailed = [[
    test tools for developing LuaMQTTT driven Lua applications
  ]],
  license = "MIT",
  homepage = "https://github.com/"..github_account_name.."/"..github_repo_name,
}

dependencies = {
  "lua >= 5.1, < 5.6",
}

build = {
  type = "builtin",

  modules = {
    ["busted-luamqttt.init"] = "src/busted-luamqttt/init.lua",
  },

  install = {
    bin = {
      ["busted-luamqttt"] = "bin/busted-luamqttt.lua",
    }
  },

  copy_directories = {
    -- can be accessed by `luarocks busted-luamqttt doc` from the commandline
    "docs",
  },
}

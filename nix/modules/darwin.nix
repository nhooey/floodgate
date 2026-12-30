self:
{
  config,
  lib,
  pkgs,
  ...
}:
let
  cfg = config.services.floodgate;
  common = import ./floodgate-common.nix { inherit lib pkgs self; };
  configFile = common.mkConfigFile cfg;
  programArgs = common.mkProgramArgs cfg configFile;
in
{
  options.services.floodgate = common.mkOptions {
    description = "floodgate macOS resource coordination daemon";
    defaultLogPath = "~/Library/Logs/floodgate.log";
  };

  config = lib.mkIf cfg.enable {
    launchd.user.agents.floodgate = {
      serviceConfig = (import ./launchd-agent.nix { inherit cfg programArgs; }).config;
    };
  };
}

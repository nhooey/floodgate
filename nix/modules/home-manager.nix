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
  isDarwin = pkgs.stdenv.hostPlatform.isDarwin;
  isLinux = pkgs.stdenv.hostPlatform.isLinux;
in
{
  options.services.floodgate = common.mkOptions {
    description = "floodgate resource coordination daemon";
    defaultLogPath = "${config.home.homeDirectory}/Library/Logs/floodgate.log";
    includeWatchdogSec = true;
  };

  config = lib.mkIf cfg.enable (
    lib.mkMerge [
      (lib.mkIf isDarwin {
        launchd.agents.floodgate = import ./launchd-agent.nix { inherit cfg programArgs; };
      })
      (lib.mkIf isLinux {
        systemd.user.services.floodgate = {
          Unit.Description = "floodgate resource coordination daemon";
          Service = common.mkSystemdBaseServiceConfig cfg configFile;
          Install.WantedBy = [ "default.target" ];
        };
      })
    ]
  );
}

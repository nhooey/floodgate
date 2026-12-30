{
  lib,
  pkgs,
  self,
}:
let
  yamlFormat = pkgs.formats.yaml { };
  defaultPkg = self.packages.${pkgs.stdenv.hostPlatform.system}.default;

  mkOptions =
    {
      description ? "floodgate resource coordination daemon",
      defaultLogPath ? null,
      includeWatchdogSec ? false,
    }:
    {
      enable = lib.mkEnableOption description;

      package = lib.mkOption {
        type = lib.types.package;
        default = defaultPkg;
        description = "The floodgate package to run.";
      };

      settings = lib.mkOption {
        type = yamlFormat.type;
        default = { };
        description = "YAML configuration settings written to floodgate.yaml and passed via --config.";
      };

      heavySlots = lib.mkOption {
        type = lib.types.nullOr lib.types.ints.positive;
        default = null;
        description = "Optional CLI override for maximum concurrent heavy-command slots in normal state.";
      };

      socketPath = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        description = "Optional override for the daemon Unix domain socket path.";
      };

      statusFile = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        description = "Optional override for the atomic JSON status snapshot path.";
      };

      jobserverFifo = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        description = "Optional override for the GNU Make 4.4 jobserver FIFO path.";
      };

      extraArgs = lib.mkOption {
        type = lib.types.listOf lib.types.str;
        default = [ ];
        description = "Additional command-line arguments passed to floodgate daemon.";
      };
    }
    // lib.optionalAttrs (defaultLogPath != null) {
      logPath = lib.mkOption {
        type = lib.types.str;
        default = defaultLogPath;
        description = "Log file path for launchd stdout/stderr.";
      };
    }
    // lib.optionalAttrs includeWatchdogSec {
      watchdogSec = lib.mkOption {
        type = lib.types.str;
        default = "30s";
        description = "systemd watchdog timeout (WatchdogSec) for daemon readiness and heartbeat supervision.";
      };
    };

  mkConfigFile = cfg: yamlFormat.generate "floodgate.yaml" cfg.settings;

  mkProgramArgs =
    cfg: configFile:
    [
      "${lib.getExe cfg.package}"
      "daemon"
      "--config"
      "${configFile}"
    ]
    ++ lib.optionals (cfg.heavySlots != null) [
      "--heavy-slots"
      (toString cfg.heavySlots)
    ]
    ++ lib.optionals (cfg.socketPath != null) [
      "--socket"
      cfg.socketPath
    ]
    ++ lib.optionals (cfg.statusFile != null) [
      "--status-file"
      cfg.statusFile
    ]
    ++ lib.optionals (cfg.jobserverFifo != null) [
      "--jobserver-fifo"
      cfg.jobserverFifo
    ]
    ++ cfg.extraArgs;

  mkSystemdBaseServiceConfig = cfg: configFile: {
    Type = "notify";
    ExecStart = lib.escapeShellArgs (mkProgramArgs cfg configFile);
    Restart = "on-failure";
    RestartSec = "5s";
    WatchdogSec = cfg.watchdogSec;
    TimeoutStartSec = "30s";
    TimeoutStopSec = "15s";
    UMask = "0077";
    NoNewPrivileges = true;
  };
in
{
  inherit
    mkOptions
    mkConfigFile
    mkProgramArgs
    mkSystemdBaseServiceConfig
    ;
}

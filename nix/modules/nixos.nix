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
  configuredRuntimeDir = cfg.settings.runtime-dir or null;
  runtimeDir = if configuredRuntimeDir != null then configuredRuntimeDir else "/run/floodgate";
  managedRoots = [
    "/run/floodgate"
    "/var/lib/floodgate"
  ];
  isManagedPath = p: lib.any (root: p == root || lib.hasPrefix "${root}/" p) managedRoots;
  extraReadWritePaths = lib.unique (
    lib.filter (p: !isManagedPath p) (
      [ runtimeDir ]
      ++ lib.optionals (cfg.socketPath != null) [ (builtins.dirOf cfg.socketPath) ]
      ++ lib.optionals (cfg.statusFile != null) [ (builtins.dirOf cfg.statusFile) ]
      ++ lib.optionals (cfg.jobserverFifo != null) [ (builtins.dirOf cfg.jobserverFifo) ]
    )
  );
  clientEnv = {
    FLOODGATE_RUNTIME_DIR = runtimeDir;
  }
  // lib.optionalAttrs (cfg.socketPath != null) {
    FLOODGATE_SOCKET = cfg.socketPath;
  }
  // lib.optionalAttrs (cfg.statusFile != null) {
    FLOODGATE_STATUS_FILE = cfg.statusFile;
  }
  // lib.optionalAttrs (cfg.jobserverFifo != null) {
    FLOODGATE_JOBSERVER_FIFO = cfg.jobserverFifo;
  };
in
{
  options.services.floodgate = common.mkOptions {
    description = "floodgate Linux resource coordination daemon";
    includeWatchdogSec = true;
  };

  config = lib.mkIf cfg.enable {
    environment.systemPackages = [ cfg.package ];
    environment.variables = clientEnv;
    systemd.globalEnvironment = clientEnv;

    systemd.services.floodgate = {
      description = "floodgate resource coordination daemon";
      wantedBy = [ "multi-user.target" ];
      serviceConfig =
        common.mkSystemdBaseServiceConfig cfg configFile
        // {
          RuntimeDirectory = "floodgate";
          RuntimeDirectoryMode = "0700";
          StateDirectory = "floodgate";
          StateDirectoryMode = "0700";
          PrivateTmp = true;
          ProtectSystem = "strict";
          ProtectHome = "read-only";
          RestrictAddressFamilies = [ "AF_UNIX" ];
          LockPersonality = true;
          ProtectKernelTunables = true;
          ProtectKernelModules = true;
          ProtectControlGroups = true;
          Environment = lib.mapAttrsToList (k: v: "${k}=${v}") clientEnv;
        }
        // lib.optionalAttrs (extraReadWritePaths != [ ]) {
          ReadWritePaths = extraReadWritePaths;
        };
    };
  };
}

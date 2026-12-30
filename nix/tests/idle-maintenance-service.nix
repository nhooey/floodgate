{
  self,
  floodgate,
  idle-maintenance,
}:
{
  name = "idle-maintenance-service";

  containers.fgidle =
    { pkgs, ... }:
    {
      imports = [
        self.nixosModules.default
        self.nixosModules.idle-maintenance
      ];

      environment.systemPackages = [ idle-maintenance ];

      services.floodgate = {
        enable = true;
        package = floodgate;
        settings = {
          sampling = {
            tick = "500ms";
            warmup = "0s";
          };
        };
      };

      services.idle-maintenance = {
        enable = true;
        package = floodgate;
        maintenancePackage = idle-maintenance;
        minHumanIdle = "0s";
        requireAcPower = false;
        headlessIsIdle = true;
        stateDir = "/var/lib/idle-maintenance";
        tasks.smoke = {
          priority = 10;
          minInterval = "1h";
          command = [
            "${pkgs.coreutils}/bin/touch"
            "/tmp/idle-maintenance-smoke-ran"
          ];
        };
      };
    };

  testScript = builtins.readFile ./idle-maintenance-service.py;
}

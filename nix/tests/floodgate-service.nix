{
  self,
  floodgate,
}:
{
  name = "floodgate-service";

  containers.fg =
    { ... }:
    {
      imports = [ self.nixosModules.default ];

      services.floodgate = {
        enable = true;
        package = floodgate;
        heavySlots = 1;
        settings = {
          sampling = {
            tick = "500ms";
            warmup = "0s";
          };
          concurrency = {
            min-slots = 1;
            max-slots = 1;
          };
        };
      };
    };

  testScript = builtins.readFile ./floodgate-service.py;
}

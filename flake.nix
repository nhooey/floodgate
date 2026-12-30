{
  description = "floodgate: macOS-aware resource coordination daemon and heavy-command gate CLI";

  inputs = {
    # Rolling unstable for current Rust toolchain and macOS SDK crates.
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-parts = {
      url = "github:hercules-ci/flake-parts";
      inputs.nixpkgs-lib.follows = "nixpkgs";
    };
    systems.url = "github:nix-systems/default";

    cli-plugins = {
      url = "github:nhooey/cli-plugins";
      inputs.nixpkgs.follows = "nixpkgs";
      inputs.flake-parts.follows = "flake-parts";
      inputs.systems.follows = "systems";
    };
    crane.url = "github:ipetkov/crane";
  };

  outputs =
    {
      self,
      flake-parts,
      systems,
      cli-plugins,
      crane,
      ...
    }@inputs:
    flake-parts.lib.mkFlake { inherit inputs; } {
      systems = import systems;

      imports = [
        inputs.flake-parts.flakeModules.partitions
      ];

      partitionedAttrs = {
        checks = "dev";
        devShells = "dev";
        formatter = "dev";
      };

      partitions.dev = {
        extraInputsFlake = ./dev;
        module = {
          imports = [ ./dev/flake-module.nix ];
        };
      };

      flake = {
        lib = {
          mkShimDir =
            {
              pkgs,
              tools,
              package ? self.packages.${pkgs.stdenv.hostPlatform.system}.default,
              name ? "floodgate-shims",
            }:
            assert builtins.isList tools;
            pkgs.linkFarm name (
              map (
                tool:
                assert builtins.isString tool && tool != "" && tool != "floodgate";
                {
                  name = "bin/${tool}";
                  path = "${package}/bin/floodgate";
                }
              ) tools
            );
        };
        darwinModules = {
          default = import ./nix/modules/darwin.nix self;
          idle-maintenance = import ./nix/modules/darwin-idle-maintenance.nix self;
        };
        nixosModules = {
          default = import ./nix/modules/nixos.nix self;
          idle-maintenance = import ./nix/modules/nixos-idle-maintenance.nix self;
        };
        homeManagerModules = {
          default = import ./nix/modules/home-manager.nix self;
          idle-maintenance = import ./nix/modules/home-idle-maintenance.nix self;
        };
      };

      perSystem =
        {
          lib,
          pkgs,
          ...
        }:
        let
          craneLib = crane.mkLib pkgs;
          craneChecks = import ./nix/crane.nix {
            inherit
              pkgs
              lib
              craneLib
              cli-plugins
              ;
          };

          floodgate = craneChecks.package;
          idle-maintenance =
            pkgs.runCommand "idle-maintenance"
              {
                meta.mainProgram = "idle-maintenance";
              }
              ''
                mkdir -p $out/bin
                ln -s ${floodgate}/bin/idle-maintenance $out/bin/idle-maintenance
              '';
        in
        {
          packages = {
            inherit floodgate idle-maintenance;
            default = floodgate;
          };

          legacyPackages = lib.optionalAttrs pkgs.stdenv.hostPlatform.isLinux {
            tests = {
              floodgate-service = pkgs.testers.runNixOSTest (
                import ./nix/tests/floodgate-service.nix {
                  inherit self floodgate;
                }
              );
              idle-maintenance-service = pkgs.testers.runNixOSTest (
                import ./nix/tests/idle-maintenance-service.nix {
                  inherit self floodgate idle-maintenance;
                }
              );
            };
          };
        };
    };
}

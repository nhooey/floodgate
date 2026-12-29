{
  inputs,
  self,
  ...
}:
{
  imports = [
    inputs.devshell.flakeModule
    inputs.treefmt-nix.flakeModule
    inputs.nix-dev-modules.flakeModules.default
  ];

  perSystem =
    {
      lib,
      pkgs,
      system,
      ...
    }:
    let
      craneLib = inputs.crane.mkLib pkgs;
      craneChecks = import ../nix/crane.nix {
        inherit pkgs lib craneLib;
        inherit (inputs) cli-plugins;
      };
      floodgate = self.packages.${system}.floodgate;
      idle-maintenance = self.packages.${system}.idle-maintenance;

      mkAttrsOption = lib.mkOption {
        type = lib.types.attrsOf lib.types.anything;
        default = { };
      };

      darwinStubModule = {
        options.launchd = {
          user.agents = mkAttrsOption;
          daemons = mkAttrsOption;
        };
      };

      nixosStubModule = {
        options.systemd = {
          services = mkAttrsOption;
          timers = mkAttrsOption;
        };
      };

      mkHomeStubModule = homeDirectory: {
        options = {
          home.homeDirectory = lib.mkOption {
            type = lib.types.str;
            default = homeDirectory;
          };
          launchd.agents = mkAttrsOption;
          systemd.user = {
            services = mkAttrsOption;
            timers = mkAttrsOption;
          };
        };
      };

      pkgsForHostPlatform =
        platform:
        pkgs
        // {
          stdenv = pkgs.stdenv // {
            hostPlatform = pkgs.stdenv.hostPlatform // platform;
          };
        };

      evalModuleWith =
        {
          stub,
          module,
          config,
          modulePkgs ? pkgs,
        }:
        lib.evalModules {
          specialArgs = {
            pkgs = modulePkgs;
          };
          modules = [
            stub
            module
            config
          ];
        };
    in
    {
      checks = craneChecks.checks // {
        inherit floodgate idle-maintenance;

        nix-modules-eval =
          let
            darwinEval = evalModuleWith {
              stub = darwinStubModule;
              module = self.darwinModules.default;
              config = {
                services.floodgate = {
                  enable = true;
                  package = floodgate;
                  settings = {
                    sampling = {
                      tick = "2s";
                      rate_window = "15s";
                      warmup = "5s";
                    };
                    memory.swapin_mib_per_s.elevated = {
                      enter = 6;
                      exit = 2;
                    };
                    backfill.qos = "default";
                    shims.nix = {
                      subcommands = [
                        "build"
                        "develop"
                        [
                          "flake"
                          "check"
                        ]
                      ];
                      passthrough_flags = [ "--dry-run" ];
                      passthrough_subcommands = [
                        "eval"
                        "fmt"
                        [
                          "develop"
                          "--command"
                        ]
                      ];
                      class_rules = [
                        {
                          class = "bulk";
                          args_contain = [
                            "/.direnv/"
                            ".direnv/"
                          ];
                        }
                      ];
                    };
                  };
                };
              };
            };

            homeEval = evalModuleWith {
              stub = mkHomeStubModule "/Users/test";
              module = self.homeManagerModules.default;
              config = {
                services.floodgate = {
                  enable = true;
                  package = floodgate;
                  settings = { };
                };
              };
            };

            darwinSvc = darwinEval.config.launchd.user.agents.floodgate.serviceConfig;
            homeSvc = homeEval.config.launchd.agents.floodgate.config;
            darwinConfigPath = builtins.elemAt darwinSvc.ProgramArguments 3;
            homeConfigPath = builtins.elemAt homeSvc.ProgramArguments 3;
          in
          assert darwinSvc.StandardOutPath == "~/Library/Logs/floodgate.log";
          assert homeSvc.StandardOutPath == "/Users/test/Library/Logs/floodgate.log";
          assert builtins.elemAt darwinSvc.ProgramArguments 2 == "--config";
          assert builtins.elemAt homeSvc.ProgramArguments 2 == "--config";
          pkgs.runCommand "floodgate-nix-modules-check" { } ''
            ${lib.getExe floodgate} config check --config ${darwinConfigPath}
            ${lib.getExe floodgate} config check --config ${homeConfigPath}
            touch $out
          '';

        idle-maintenance-modules-eval =
          let
            sampleTasks = {
              second-pass = {
                priority = 20;
                minInterval = "24h";
                lowDiskInterval = "4h";
                command = [
                  "/bin/sh"
                  "-c"
                  "echo second"
                ];
              };
              first-pass = {
                priority = 10;
                minInterval = "12h";
                command = [
                  "/bin/sh"
                  "-c"
                  "echo first"
                ];
              };
            };

            baseMaintConfig = {
              enable = true;
              package = floodgate;
              maintenancePackage = idle-maintenance;
              lowDiskThresholdGib = 40;
              tasks = sampleTasks;
            };

            darwinMaintEval = evalModuleWith {
              stub = darwinStubModule;
              module = self.darwinModules.idle-maintenance;
              config.services.idle-maintenance = baseMaintConfig // {
                minHumanIdle = "10m";
                requireAcPower = true;
              };
            };

            darwinDaemonEval = evalModuleWith {
              stub = darwinStubModule;
              module = self.darwinModules.idle-maintenance;
              config.services.idle-maintenance = baseMaintConfig // {
                systemDaemon = true;
              };
            };

            nixosMaintEval = evalModuleWith {
              stub = nixosStubModule;
              module = self.nixosModules.idle-maintenance;
              config.services.idle-maintenance = baseMaintConfig // {
                minHumanIdle = "10m";
                requireAcPower = true;
              };
            };

            hmDarwinEval = evalModuleWith {
              modulePkgs = pkgsForHostPlatform {
                isDarwin = true;
                isLinux = false;
              };
              stub = mkHomeStubModule "/Users/example";
              module = self.homeManagerModules.idle-maintenance;
              config.services.idle-maintenance = baseMaintConfig;
            };

            hmLinuxEval = evalModuleWith {
              modulePkgs = pkgsForHostPlatform {
                isDarwin = false;
                isLinux = true;
              };
              stub = mkHomeStubModule "/home/example";
              module = self.homeManagerModules.idle-maintenance;
              config.services.idle-maintenance = baseMaintConfig // {
                requireAcPower = true;
              };
            };

            darwinSvc = darwinMaintEval.config.launchd.user.agents.idle-maintenance.serviceConfig;
            darwinDaemonSvc = darwinDaemonEval.config.launchd.daemons.idle-maintenance.serviceConfig;
            nixosSvc = nixosMaintEval.config.systemd.services.idle-maintenance;
            nixosTimer = nixosMaintEval.config.systemd.timers.idle-maintenance;
            hmDarwinSvc = hmDarwinEval.config.launchd.agents.idle-maintenance.config;
            hmLinuxSvc = hmLinuxEval.config.systemd.user.services.idle-maintenance;
            hmLinuxTimer = hmLinuxEval.config.systemd.user.timers.idle-maintenance;

            findConfigArg =
              args:
              let
                idx = lib.lists.findFirstIndex (a: a == "--config") null args;
              in
              builtins.elemAt args (idx + 1);

            darwinIr = findConfigArg darwinSvc.ProgramArguments;
            hmDarwinIr = findConfigArg hmDarwinSvc.ProgramArguments;
          in
          assert darwinSvc.StartInterval == 1800;
          assert darwinSvc.ProcessType == "Background";
          assert darwinSvc.LowPriorityIO == true;
          assert darwinSvc.LowPriorityBackgroundIO == true;
          assert darwinSvc.Nice == 20;
          assert builtins.elem "--class" darwinSvc.ProgramArguments;
          assert builtins.elem "idle" darwinSvc.ProgramArguments;
          assert builtins.elem "--try" darwinSvc.ProgramArguments;
          assert builtins.elem "--skip-exit-zero" darwinSvc.ProgramArguments;
          assert builtins.elem "--require-ac" darwinSvc.ProgramArguments;
          assert builtins.elem "drain" darwinSvc.ProgramArguments;
          assert darwinDaemonSvc.StartInterval == 1800;
          assert nixosSvc.unitConfig.ConditionACPower == true;
          assert nixosSvc.serviceConfig.CPUSchedulingPolicy == "idle";
          assert nixosSvc.serviceConfig.IOSchedulingClass == "idle";
          assert nixosSvc.serviceConfig.Nice == 19;
          assert lib.hasInfix "run --class idle --try --skip-exit-zero" nixosSvc.serviceConfig.ExecStart;
          assert nixosTimer.timerConfig.OnUnitActiveSec == "30m";
          assert nixosTimer.timerConfig.OnBootSec == "15m";
          assert nixosTimer.timerConfig.Persistent == false;
          assert hmDarwinSvc.StartInterval == 1800;
          assert hmDarwinSvc.ProcessType == "Background";
          assert hmDarwinSvc.Nice == 20;
          assert hmLinuxSvc.Unit.ConditionACPower == true;
          assert hmLinuxSvc.Service.CPUSchedulingPolicy == "idle";
          assert hmLinuxSvc.Service.IOSchedulingClass == "idle";
          assert hmLinuxSvc.Service.Nice == 19;
          assert hmLinuxTimer.Timer.OnUnitActiveSec == "30m";
          assert hmLinuxTimer.Timer.OnBootSec == "15m";
          assert hmLinuxTimer.Timer.Persistent == false;
          pkgs.runCommand "idle-maintenance-modules-check" { } ''
            ${lib.getExe idle-maintenance} config check --config ${darwinIr}
            ${lib.getExe idle-maintenance} config check --config ${hmDarwinIr}
            touch $out
          '';

        mk-shim-dir-check =
          let
            shimDir = self.lib.mkShimDir {
              inherit pkgs;
              tools = [
                "example-build"
                "example-check"
              ];
            };
          in
          pkgs.runCommand "floodgate-mk-shim-dir-check"
            {
              env = {
                SHIM_DIR = "${shimDir}";
                FLOODGATE_BIN = "${floodgate}/bin/floodgate";
                EXAMPLE_BUILD_FIXTURE = "${../tests/fixtures/shims/example-build.sh}";
              };
            }
            ''
              ${pkgs.runtimeShell} ${../tests/checks/mk-shim-dir-check.sh}
            '';
      };

      nixDevModules = {
        analysisShell = {
          enable = true;
          name = "floodgate-analysis";
          languages = [ "rust" ];
          extraPackages = [
            pkgs.cargo
            pkgs.rustc
          ]
          ++ lib.optionals pkgs.stdenv.hostPlatform.isDarwin [
            pkgs.libiconv
          ];
        };

        plansCheck = {
          enable = true;
          root = ../.;
          plansPackage = inputs.declarative-plans.packages.${system}.plans;
        };

        treefmtPresets = {
          enable = true;
          markdown = false;
          rust = true;
          shell = false;
        };
      };

      devshells.default = {
        name = "floodgate";
        motd = "floodgate devshell — run `menu` to list commands.";
        packages = [
          pkgs.cargo
          pkgs.cargo-nextest
          pkgs.clippy
          pkgs.rustc
          pkgs.rustfmt
        ]
        ++ lib.optionals pkgs.stdenv.hostPlatform.isDarwin [
          pkgs.libiconv
        ];
        commands = [
          # build
          {
            category = "build";
            name = "build";
            help = "Build the floodgate crate";
            command = "cargo build";
          }

          # check
          {
            category = "check";
            name = "clippy";
            help = "Run clippy with warnings denied";
            command = "cargo clippy --all-targets -- -D warnings";
          }
          {
            category = "check";
            name = "fmt";
            help = "Format Nix and Rust files";
            command = "nix fmt";
          }
          {
            category = "check";
            name = "tests";
            help = "Run unit and integration tests";
            command = "cargo test";
          }

          # maintenance
          {
            category = "maintenance";
            name = "update-flake";
            help = "Update flake.lock inputs";
            command = "nix flake update";
          }
        ];
      };
    };
}

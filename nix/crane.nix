{
  pkgs,
  lib,
  craneLib,
  cli-plugins,
}:
cli-plugins.lib.mkCraneChecks {
  inherit pkgs lib craneLib;
  root = ../.;
  pname = "floodgate";
  extraFilesets = [
    ../config
    ../tests/fixtures
    ../tests/snapshots
  ];
  extraEnv = lib.optionalAttrs pkgs.stdenv.hostPlatform.isDarwin {
    LIBCLANG_PATH = "${pkgs.llvmPackages.libclang.lib}/lib";
  };
  nextestArgs = "--no-fail-fast";
  includeBuildCheck = false;
  extraPackageArgs = {
    meta.mainProgram = "floodgate";
  };
}

{
  cfg,
  programArgs,
}:
{
  enable = true;
  config = {
    ProgramArguments = programArgs;
    RunAtLoad = true;
    KeepAlive = true;
    ProcessType = "Standard";
    StandardOutPath = cfg.logPath;
    StandardErrorPath = cfg.logPath;
  };
}

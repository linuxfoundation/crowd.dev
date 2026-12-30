{ profile ? "scaffold" }:
let
  pkgs = import ./pinned.nix { };
  databaseTools = [
    (import ./postgres14.nix { })
    pkgs.flyway
    pkgs.netcat-gnu
  ];
  profileTools = {
    insights = [ ];
    database = databaseTools;
    scaffold = databaseTools ++ [
      pkgs.redis
      pkgs.temporal-cli
      pkgs.apacheKafka
      pkgs.jq
      pkgs.curl
      pkgs.uv
    ];
  };
in
pkgs.buildEnv {
  name = "crowd-stacks-${profile}";
  paths = [ pkgs.process-compose ] ++ profileTools.${profile};
}

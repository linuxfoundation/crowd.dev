# Newer nixpkgs removed PostgreSQL 14; keep the local data directory and CI on the same major.
{ system ? builtins.currentSystem }:
let
  pkgs = import (builtins.fetchTarball {
    url = "https://codeload.github.com/NixOS/nixpkgs/tar.gz/fabb8c9deee281e50b1065002c9828f2cf7b2239";
    sha256 = "15gvdgdqsxjjihq1r66qz1q97mlcaq1jbpkhbx287r5py2vy38b1";
  }) { inherit system; };
in
pkgs.postgresql_14.withPackages (p: [ p.pg_partman ])

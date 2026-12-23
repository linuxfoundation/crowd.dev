# nixos-26.11 channel snapshot, 2026-12-23
{ system ? builtins.currentSystem }:
import (builtins.fetchTarball {
  url = "https://codeload.github.com/NixOS/nixpkgs/tar.gz/1fbe61b5b2777efca71359c92e61e1a638760997";
  sha256 = "0vv3cwqzms32d2qhqdjp9dk935w166qyd1fs3hi7y74p761654dw";
}) { inherit system; }

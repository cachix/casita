#!/usr/bin/env bash
set -euo pipefail

# Bootstrap from the same nixpkgs revision as the project shell. The
# runner's nixpkgs registry can advance independently of devenv.lock.
rev=$(jq -er '.nodes["nixpkgs-src"].locked.rev' devenv.lock)
nix profile add "github:NixOS/nixpkgs/$rev#devenv"

{
  inputs = {
    nixpkgs.url = "github:nixos/nixpkgs/nixos-unstable";
    flake-parts.url = "github:hercules-ci/flake-parts";
    mattware = {
      url = "github:mattrobenolt/nixpkgs";
      inputs.nixpkgs.follows = "nixpkgs";
    };
    # Only for baskingspot-lint (the shared ast-grep house rules). The Zig
    # toolchain stays nixpkgs' zig_0_17.
    baskingspot = {
      url = "github:baskingspot/nix";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs =
    inputs@{
      flake-parts,
      mattware,
      baskingspot,
      ...
    }:
    flake-parts.lib.mkFlake { inherit inputs; } {
      systems = [
        "x86_64-linux"
        "aarch64-linux"
        "aarch64-darwin"
      ];

      perSystem =
        { system, ... }:
        let
          pkgs = inputs.nixpkgs.legacyPackages.${system}.extend mattware.overlays.default;
        in
        {
          formatter = pkgs.nixfmt-tree;

          devShells.default = pkgs.mkShell {
            packages = with pkgs; [
              etcd
              openssl.dev
              openssl.out
              pkg-config
              protobuf
              zig_0_17
              zls_0_17
              ziglint
              zigdoc
            ] ++ [ baskingspot.packages.${system}.baskingspot-lint ];

            shellHook = ''
              unset NIX_CFLAGS_COMPILE
            '';
          };
        };
    };
}

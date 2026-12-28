{
  inputs = {
    nixpkgs.url = "github:nixos/nixpkgs/nixos-unstable";
    flake-parts.url = "github:hercules-ci/flake-parts";
    # The Zig toolchain, selected by build.zig.zon: the compiler, zls,
    # ziglint, and zigdoc. Also carries baskingspot-lint (the shared ast-grep
    # house rules).
    baskingspot = {
      url = "github:baskingspot/nix";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs =
    inputs@{
      flake-parts,
      nixpkgs,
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
          pkgs = import nixpkgs {
            inherit system;
            overlays = [ baskingspot.overlays.default ];
          };
          # The floor in build.zig.zon picks the release line, and the newest
          # patch in it is the compiler.
          toolchain = pkgs.zig-bin.fromBuildZon ./build.zig.zon;
        in
        {
          formatter = pkgs.nixfmt-tree;

          devShells.default = pkgs.mkShell {
            packages =
              with pkgs;
              [
                toolchain.complete
                etcd
                openssl.dev
                openssl.out
                pkg-config
                protobuf
              ]
              ++ [ baskingspot.packages.${system}.baskingspot-lint ];

            shellHook = ''
              unset NIX_CFLAGS_COMPILE
            '';
          };
        };
    };
}

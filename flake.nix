{
  description = "実装して学ぶ分散合意";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

  outputs =
    { nixpkgs, ... }:
    let
      systems = [
        "x86_64-linux"
        "aarch64-linux"
        "aarch64-darwin"
      ];
    in
    {
      devShells = nixpkgs.lib.genAttrs systems (
        system:
        let
          pkgs = nixpkgs.legacyPackages.${system};
          beam = pkgs.beam27Packages;
        in
        {
          default = pkgs.mkShellNoCC {
            packages = [
              beam.elixir_1_18
              beam.erlang

              pkgs.jdk21
              pkgs.leiningen

              pkgs.tlaplus
            ];
          };
        }
      );
    };
}


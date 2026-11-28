{
  description = "soulseek-client, a Soulseek client library on tokio";

  inputs.ci.url = "github:tetra-fox/ci";

  outputs = {ci, ...}: {
    devShells = ci.lib.eachSystem ci.lib.systems (
      pkgs: let
        tools = with pkgs; [
          (ci.lib.toolchain pkgs ./rust-toolchain.toml)
          cargo-nextest
          just
          git
          shellcheck
          (callPackage ./nix/soulfind.nix {})
        ];
      in {
        default = pkgs.mkShell {
          packages = tools;

          env.RUST_BACKTRACE = "1";
        };

        msrv = pkgs.mkShell {packages = [(ci.lib.msrv pkgs ./Cargo.toml)];};

        # the other clients interop/run.sh runs the crate against, and what it isolates them with
        interop = pkgs.mkShell {
          packages =
            tools
            ++ (with pkgs; [
              slskd
              nicotine-plus
              curl
              iproute2
              util-linux
            ]);
        };
      }
    );

    formatter = ci.formatter;
  };
}

{
  description = "soulseek-client, a Soulseek client library on tokio";

  inputs.devkit.url = "github:tetra-fox/devkit";

  outputs = {devkit, ...}: {
    devShells = devkit.lib.eachSystem devkit.lib.systems (
      pkgs: let
        tools = with pkgs; [
          (devkit.lib.toolchain pkgs ./rust-toolchain.toml)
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

        msrv = pkgs.mkShell {packages = [(devkit.lib.msrv pkgs ./Cargo.toml)];};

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

    formatter = devkit.formatter;
  };
}

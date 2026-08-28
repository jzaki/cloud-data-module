{
  description = "Logos Cloud Data Module";

  inputs = {
    logos-module-builder.url = "github:logos-co/logos-module-builder/0.2.6";
    nix-bundle-lgx.url = "github:logos-co/nix-bundle-lgx";
    delivery_module.url = "github:logos-co/logos-delivery-module/v0.2.1";
    delivery_module.inputs.logos-module-builder.follows = "logos-module-builder";
    storage_module.url = "github:logos-co/logos-storage-module/v2.1.2";
    storage_module.inputs.logos-module-builder.follows = "logos-module-builder";
  };

  outputs = inputs@{ logos-module-builder, ... }:
    logos-module-builder.lib.mkLogosModule {
      src = ./.;
      configFile = ./metadata.json;
      flakeInputs = inputs;
      tests = {
        dir = ./tests;
        # KNOWN BROKEN: `nix build .#unit-tests` (and so `nix flake check`)
        # does not compile, and has not since before the v0.2.1/v2.1.2 bump.
        #
        # mkLogosModuleTests.nix does not generate dependency wrappers at all
        # — it copies each dep's own ${dep}/include, which is Qt-style
        # (QString/QByteArray). The module itself is std-style
        # (StdLogosResult/std::string) because metadata.json says
        # "interface": "universal", and the main build agrees: logos-plugin-qt's
        # buildPlugin *generates* the wrappers ("api-style=lp") rather than
        # copying them, which is why `nix build` is fine.
        #
        # The hook below cannot bridge that gap and is kept only because it
        # still refreshes logos_sdk.h: --general-only suppresses dependency-
        # wrapper generation entirely, and the logos-cpp-generator on the test
        # derivation's PATH has no --api-style flag at all (it parses and
        # ignores it). The real fix belongs upstream in mkLogosModuleTests.nix,
        # which should generate dependency wrappers in the consuming module's
        # api style the way buildPlugin does.
        preConfigure = ''
          if command -v logos-cpp-generator &>/dev/null; then
            logos-cpp-generator --metadata ./metadata.json --general-only \
              --api-style std --output-dir ./generated_code
          fi
        '';
      };
    };
}

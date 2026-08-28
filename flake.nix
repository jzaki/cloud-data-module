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
        # mkLogosModuleTests.nix always invokes logos-cpp-generator without
        # --api-style, so dependency wrappers default to Qt (QString-based)
        # even though metadata.json's "interface": "universal" makes the
        # module itself build std-style (StdLogosResult/std::string). Force
        # a regeneration in the same style the impl actually uses.
        preConfigure = ''
          if command -v logos-cpp-generator &>/dev/null; then
            logos-cpp-generator --metadata ./metadata.json --general-only \
              --api-style std --output-dir ./generated_code
          fi
        '';
      };
    };
}

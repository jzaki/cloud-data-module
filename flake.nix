{
  description = "Logos Cloud Data Module";

  inputs = {
    logos-module-builder.url = "github:logos-co/logos-module-builder";
    nix-bundle-lgx.url = "github:logos-co/nix-bundle-lgx";
    delivery_module.url = "github:logos-co/logos-delivery-module/v0.1.3";
    storage_module.url = "github:logos-co/logos-storage-module/v2.0.1";
  };

  outputs = inputs@{ logos-module-builder, ... }:
    logos-module-builder.lib.mkLogosModule {
      src = ./.;
      configFile = ./metadata.json;
      flakeInputs = inputs;
      tests = {
        dir = ./tests;
      };
    };
}

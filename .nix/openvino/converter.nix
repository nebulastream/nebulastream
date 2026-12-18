{
  autoPatchelfHook,
  fetchPypi,
  ocl-icd,
  openvinoVersion,
  python313Packages,
  runCommand,
  stdenv,
  zlib,
}:

let
  inherit (python313Packages) buildPythonPackage packaging;
  system = stdenv.hostPlatform.system;

  binaryWheel =
    {
      pname,
      version,
      wheelVersion ? version,
      wheels,
      buildInputs ? [ ],
      ...
    }@args:
    buildPythonPackage (
      (removeAttrs args [
        "wheelVersion"
        "wheels"
      ])
      // {
        format = "wheel";
        src = fetchPypi (
          {
            inherit pname;
            version = wheelVersion;
            format = "wheel";
            dist = "cp313";
            python = "cp313";
            abi = "cp313";
          }
          // wheels.${system}
        );
        nativeBuildInputs = [ autoPatchelfHook ];
        buildInputs = [ stdenv.cc.cc.lib ] ++ buildInputs;
      }
    );

  numpy = binaryWheel {
    pname = "numpy";
    version = "2.2.6";
    wheels = {
      x86_64-linux = {
        platform = "manylinux_2_17_x86_64.manylinux2014_x86_64";
        hash = "sha256-G8I6eb+rxdBW0Qb5vvuNUMMc7S+8cO7bgVWux0pFeY8=";
      };
      aarch64-linux = {
        platform = "manylinux_2_17_aarch64.manylinux2014_aarch64";
        hash = "sha256-+ScpyVRoovTxXpu5TEMqkinQ1Q3mcwQ5liepQyAbqi8=";
      };
    };
    buildInputs = [ zlib ];
    pythonImportsCheck = [ "numpy" ];
  };

  telemetry = buildPythonPackage rec {
    pname = "openvino-telemetry";
    version = "2025.2.0";
    format = "wheel";
    src = fetchPypi {
      pname = "openvino_telemetry";
      inherit version format;
      dist = "py3";
      python = "py3";
      hash = "sha256-vLZn6DpE8gLs9M+kkoFxXG1+IUmdrsBP+FO3+WSDNZk=";
    };
  };

  openvino = binaryWheel {
    pname = "openvino";
    version = openvinoVersion;
    wheelVersion = "${openvinoVersion}-19807";
    wheels = {
      x86_64-linux = {
        platform = "manylinux2014_x86_64";
        hash = "sha256-55tygNEzUNyD+D6GeZ1e73Hwkzj39bnyahUw5n+Op2U=";
      };
      aarch64-linux = {
        platform = "manylinux_2_35_aarch64";
        hash = "sha256-wVbFSCvwE9EQW/9ngfI8JkgNW/Sl054eFJcPFwtu0J4=";
      };
    };
    buildInputs = if stdenv.hostPlatform.isx86_64 then [ ocl-icd ] else [ ];
    dependencies = [
      numpy
      telemetry
      packaging
    ];
  };
in
runCommand "openvino-converter-${openvinoVersion}" { } ''
  mkdir -p "$out/bin"
  ln -s ${openvino}/bin/ovc "$out/bin/ovc"
  "$out/bin/ovc" --version
''

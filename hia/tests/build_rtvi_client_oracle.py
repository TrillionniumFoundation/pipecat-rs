"""Build the unchanged original RTVI client_command parser as a test-only oracle."""
import argparse
from pathlib import Path
from build_rtvi_audio_oracle import build


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True)
    parser.add_argument("--cargo", default="cargo")
    parser.add_argument("--rustc")
    args = parser.parse_args()
    artifact = build(args.output, args.cargo, args.rustc,
                     bridge=Path(__file__).with_name("rtvi_client_oracle.rs"),
                     profile="client")
    print(artifact)


if __name__ == "__main__":
    main()


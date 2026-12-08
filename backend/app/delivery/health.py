import argparse
import json
import time
from pathlib import Path


class Health:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.temporary = path.with_suffix(path.suffix + ".tmp")

    def report(self, state: str) -> None:
        self.temporary.write_text(json.dumps({"state": state, "timestamp": time.time()}) + "\n")
        self.temporary.replace(self.path)


def main() -> None:
    parser = argparse.ArgumentParser(description="Check the latest worker or relay heartbeat")
    parser.add_argument("path", type=Path)
    parser.add_argument("--max-age", type=float, default=60)
    args = parser.parse_args()
    try:
        raw = args.path.read_text()
        status = json.loads(raw)
        healthy = (
            status["state"] == "ready" and 0 <= time.time() - status["timestamp"] <= args.max_age
        )
    except (OSError, ValueError, KeyError, TypeError):
        raise SystemExit("No valid heartbeat") from None
    print(raw.strip())
    raise SystemExit(0 if healthy else 1)


if __name__ == "__main__":
    main()

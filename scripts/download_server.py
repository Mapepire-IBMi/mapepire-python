"""Replace the committed Mapepire Server JAR after bumping SERVER_VERSION, checking its SHA-256."""

import hashlib
import urllib.request

from mapepire_python.client.single import BUNDLED_JAR, SERVER_SHA256, SERVER_VERSION

URL = (
    "https://github.com/Mapepire-IBMi/mapepire-server/releases/download/"
    f"v{SERVER_VERSION}/mapepire-server.jar"
)


def main() -> None:
    with urllib.request.urlopen(URL) as response:
        data = response.read()
    digest = hashlib.sha256(data).hexdigest()
    if digest != SERVER_SHA256:
        raise SystemExit(f"SHA-256 mismatch for {URL}: expected {SERVER_SHA256}, got {digest}")
    for old in BUNDLED_JAR.parent.glob("mapepire-server-*.jar"):
        old.unlink()
    BUNDLED_JAR.write_bytes(data)
    print(f"Saved {BUNDLED_JAR}")


if __name__ == "__main__":
    main()

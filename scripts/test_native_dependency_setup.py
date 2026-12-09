import hashlib
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import textwrap
import unittest

ROOT = Path(__file__).resolve().parents[1]

FAKE_TOOLS = {
    "uname": """\
        #!/bin/sh
        case "${1:-}" in
            -m) printf '%s\\n' x86_64 ;;
            *) printf '%s\\n' Linux ;;
        esac
        """,
    "curl": """\
        #!/bin/sh
        set -eu
        output=""
        while [ "$#" -gt 0 ]; do
            if [ "$1" = "-o" ]; then
                shift
                output="$1"
            fi
            shift
        done
        attempts=$(( $(cat "$FAKE_CURL_ATTEMPTS" 2>/dev/null || echo 0) + 1 ))
        printf '%s\\n' "$attempts" > "$FAKE_CURL_ATTEMPTS"
        if [ -n "${FAKE_CURL_SIGNAL:-}" ]; then
            kill -s "$FAKE_CURL_SIGNAL" "$PPID"
            exit 56
        fi
        [ "$attempts" -gt "${FAKE_CURL_FAILURES:-0}" ] || exit 56
        cp "$FAKE_CURL_BODY" "$output"
        """,
    "unzip": """\
        #!/bin/sh
        set -eu
        member=""
        dest=""
        while [ "$#" -gt 0 ]; do
            case "$1" in
                -d) shift; dest="$1" ;;
                include/dave/dave.h|lib/libdave.so) member="$1" ;;
            esac
            shift
        done
        mkdir -p "$dest"
        touch "$dest/$(basename "$member")"
        """,
    "pkg-config": """\
        #!/bin/sh
        if [ "${1:-}" = "--exists" ] && [ "${2:-}" = "dave" ]; then
            old_ifs=$IFS
            IFS=:
            for dir in ${PKG_CONFIG_PATH:-}; do
                [ -f "$dir/dave.pc" ] && exit 0
            done
            IFS=$old_ifs
        fi
        exit 1
        """,
}

FAKE_SOURCE_INSTALLER = """\
    #!/bin/sh
    set -eu
    mkdir -p "$HOME/.local/lib/pkgconfig" "$HOME/.local/include"
    printf 'prefix=%s\\nName: dave\\nVersion: %s\\n' "$HOME/.local" "$1" > "$HOME/.local/lib/pkgconfig/dave.pc"
    touch "$HOME/.local/lib/libdave.so" "$HOME/.local/include/dave.h"
    """


class InstallLibdaveTest(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)
        self.local_prefix = self.tmp / "custom-prefix"
        self.attempts = self.tmp / "curl-attempts"
        fake_bin = self.tmp / "bin"
        fake_bin.mkdir()
        for name, script in FAKE_TOOLS.items():
            tool = fake_bin / name
            tool.write_text(textwrap.dedent(script), encoding="utf-8")
            tool.chmod(0o755)
        self.env = {
            **os.environ,
            "DOWNLOAD_RETRY_DELAY": "0",
            "DYLD_LIBRARY_PATH": "",
            "FAKE_CURL_ATTEMPTS": str(self.attempts),
            "HOME": str(self.tmp / "real-home"),
            "LD_LIBRARY_PATH": "",
            "LOCAL_PREFIX": str(self.local_prefix),
            "PATH": f"{fake_bin}{os.pathsep}{os.environ['PATH']}",
            "PKG_CONFIG_PATH": "",
            "SHELL": "/bin/sh",
            "TMPDIR": str(self.tmp),
        }

    def serve(self, body: bytes) -> str:
        served = self.tmp / "served-download"
        served.write_bytes(body)
        self.env["FAKE_CURL_BODY"] = str(served)
        return hashlib.sha256(body).hexdigest()

    def serve_prebuilt_archive(self) -> None:
        self.env["LIBDAVE_LINUX_X64_BORINGSSL_SHA256"] = self.serve(b"fake prebuilt libdave archive")

    def run_installer(self, expected_returncode: int = 0) -> None:
        result = subprocess.run(
            ["sh", "scripts/install_libdave.sh"],
            cwd=ROOT,
            env=self.env,
            capture_output=True,
            text=True,
            check=False,
            preexec_fn=lambda: signal.signal(signal.SIGINT, signal.SIG_DFL),
        )
        self.assertEqual(
            expected_returncode,
            result.returncode,
            msg=f"stdout={result.stdout!r}\nstderr={result.stderr!r}",
        )

    def curl_attempts(self) -> int:
        return int(self.attempts.read_text(encoding="utf-8"))

    def assert_no_temporary_downloads_left(self) -> None:
        for pattern in ("libdave_prebuilt.*", "libdave_install.*", "libdave_home.*"):
            self.assertEqual([], list(self.tmp.glob(pattern)), pattern)

    def test_prebuilt_install_writes_pkg_config_and_removes_the_archive(self) -> None:
        self.serve_prebuilt_archive()

        self.run_installer()

        self.assertTrue((self.local_prefix / "include/dave.h").exists())
        self.assertTrue((self.local_prefix / "lib/libdave.so").exists())
        self.assertTrue((self.local_prefix / "lib/pkgconfig/dave.pc").exists())
        self.assertEqual(1, self.curl_attempts())
        self.assert_no_temporary_downloads_left()

    def test_prebuilt_download_retries_a_transient_failure(self) -> None:
        self.serve_prebuilt_archive()
        self.env["FAKE_CURL_FAILURES"] = "1"

        self.run_installer()

        self.assertEqual(2, self.curl_attempts())
        self.assertTrue((self.local_prefix / "lib/libdave.so").exists())

    def test_interrupted_download_removes_the_archive_and_exits_with_the_signal_status(self) -> None:
        for signal_name, returncode in (("INT", 130), ("TERM", 143)):
            with self.subTest(signal=signal_name):
                self.serve_prebuilt_archive()
                self.env["FAKE_CURL_SIGNAL"] = signal_name

                self.run_installer(expected_returncode=returncode)

                self.assert_no_temporary_downloads_left()
                self.assertFalse((self.local_prefix / "lib/libdave.so").exists())

    def test_source_build_installs_into_local_prefix_without_touching_home(self) -> None:
        self.env.update(
            {
                "FORCE_BUILD": "1",
                "GODAVE_INSTALLER_COMMIT": "fake-installer-commit",
                "GODAVE_INSTALLER_SHA256": self.serve(
                    textwrap.dedent(FAKE_SOURCE_INSTALLER).encode()
                ),
            }
        )

        self.run_installer()

        pkg_config = self.local_prefix / "lib/pkgconfig/dave.pc"
        self.assertIn(f"prefix={self.local_prefix}", pkg_config.read_text(encoding="utf-8"))
        self.assertTrue((self.local_prefix / "lib/libdave.so").exists())
        self.assertFalse((self.tmp / "real-home/.local").exists())
        self.assert_no_temporary_downloads_left()


if __name__ == "__main__":
    unittest.main()

import hashlib
import os
from pathlib import Path
import subprocess
import tempfile
import textwrap
import unittest

ROOT = Path(__file__).resolve().parents[1]
PINNED_RELEASE_TAG = "v2.0.0/cpp"
PREBUILT_SUCCESS_MESSAGE = "libdave prebuilt asset installed"
SOURCE_SUCCESS_MESSAGE = "libdave pkg-config metadata is available"

FAKE_UNAME = """\
#!/bin/sh
case "${1:-}" in
    -m) printf '%s\\n' x86_64 ;;
    *) printf '%s\\n' Linux ;;
esac
"""

FAKE_CURL = """\
#!/bin/sh
set -eu
output=""
url=""
while [ "$#" -gt 0 ]; do
    case "$1" in
        -o) shift; output="$1" ;;
        http://*|https://*) url="$1" ;;
    esac
    shift || break
done
printf '%s\\n' "$url" >> "$FAKE_CURL_URLS"
case "$url" in
    *.zip) cp "$FAKE_LIBDAVE_PREBUILT" "$output" ;;
    *) cp "$FAKE_LIBDAVE_INSTALLER" "$output" ;;
esac
"""

FAKE_UNZIP = """\
#!/bin/sh
set -eu
member=""
dest=""
while [ "$#" -gt 0 ]; do
    case "$1" in
        -d) shift; dest="$1" ;;
        include/dave/dave.h|lib/libdave.so) member="$1" ;;
    esac
    shift || break
done
if [ "$member" = "${FAKE_UNZIP_FAILING_MEMBER:-}" ]; then
    printf 'unzip: cannot extract %s\\n' "$member" >&2
    exit 9
fi
mkdir -p "$dest"
touch "$dest/$(basename "$member")"
"""

FAKE_SOURCE_INSTALLER_WITHOUT_LIBRARY = """\
#!/bin/sh
exit 0
"""


class InstallerSandbox:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.prefix = root / "prefix"
        self.curl_urls = root / "curl-urls"
        self.prebuilt = root / "fake-libdave-prebuilt.zip"
        self.source_installer = root / "fake-libdave-install.sh"
        self.empty_pkg_config_dir = root / "no-system-pkgconfig"
        self.bin = root / "bin"
        self.bin.mkdir()
        self.empty_pkg_config_dir.mkdir()
        self.prebuilt.write_bytes(b"fake prebuilt libdave archive")
        self.source_installer.write_text(FAKE_SOURCE_INSTALLER_WITHOUT_LIBRARY, encoding="utf-8")
        for name, body in (("uname", FAKE_UNAME), ("curl", FAKE_CURL), ("unzip", FAKE_UNZIP)):
            executable = self.bin / name
            executable.write_text(body, encoding="utf-8")
            executable.chmod(0o755)

    @property
    def pkg_config_file(self) -> Path:
        return self.prefix / "lib/pkgconfig/dave.pc"

    def downloads(self) -> list[str]:
        if not self.curl_urls.exists():
            return []
        return self.curl_urls.read_text(encoding="utf-8").splitlines()

    def seed_install(self, *, version: str, library: str | None) -> None:
        self.pkg_config_file.parent.mkdir(parents=True)
        self.pkg_config_file.write_text(
            textwrap.dedent(
                f"""\
                prefix={self.prefix}
                exec_prefix=${{prefix}}
                libdir=${{exec_prefix}}/lib
                includedir=${{prefix}}/include

                Name: dave
                Description: seeded libdave
                Version: {version}
                Libs: -L${{libdir}} -ldave
                Cflags: -I${{includedir}}
                """
            ),
            encoding="utf-8",
        )
        if library is not None:
            (self.prefix / "lib" / library).touch()

    def run(self, **overrides: str) -> subprocess.CompletedProcess[str]:
        env = os.environ.copy()
        env.pop("FORCE_BUILD", None)
        env.update(
            {
                "DOWNLOAD_RETRIES": "1",
                "DYLD_LIBRARY_PATH": "",
                "FAKE_CURL_URLS": str(self.curl_urls),
                "FAKE_LIBDAVE_INSTALLER": str(self.source_installer),
                "FAKE_LIBDAVE_PREBUILT": str(self.prebuilt),
                "GODAVE_INSTALLER_SHA256": hashlib.sha256(self.source_installer.read_bytes()).hexdigest(),
                "HOME": str(self.root / "home"),
                "LD_LIBRARY_PATH": "",
                "LIBDAVE_LINUX_X64_BORINGSSL_SHA256": hashlib.sha256(self.prebuilt.read_bytes()).hexdigest(),
                "LIBDAVE_RELEASE_TAG": PINNED_RELEASE_TAG,
                "LOCAL_PREFIX": str(self.prefix),
                "PATH": f"{self.bin}{os.pathsep}{env['PATH']}",
                "PKG_CONFIG_LIBDIR": str(self.empty_pkg_config_dir),
                "PKG_CONFIG_PATH": "",
                "SHELL": "/bin/sh",
                "TMPDIR": str(self.root),
            }
        )
        env.update(overrides)
        return subprocess.run(
            ["sh", "scripts/install_libdave.sh"],
            cwd=ROOT,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )


class InstallLibdaveExtractionTest(unittest.TestCase):
    def describe(self, result: subprocess.CompletedProcess[str]) -> str:
        return f"stdout={result.stdout!r}\nstderr={result.stderr!r}"

    def test_failed_extraction_fails_the_install_and_the_next_run_installs_again(self) -> None:
        for failing_member in ("include/dave/dave.h", "lib/libdave.so"):
            with self.subTest(failing_member=failing_member), tempfile.TemporaryDirectory() as tmp:
                sandbox = InstallerSandbox(Path(tmp))

                failed = sandbox.run(FAKE_UNZIP_FAILING_MEMBER=failing_member)

                self.assertNotEqual(0, failed.returncode, msg=self.describe(failed))
                self.assertNotIn(PREBUILT_SUCCESS_MESSAGE, failed.stdout)
                self.assertFalse((sandbox.prefix / "lib/libdave.so").exists())
                self.assertFalse(sandbox.pkg_config_file.exists())

                retried = sandbox.run()

                self.assertEqual(0, retried.returncode, msg=self.describe(retried))
                self.assertEqual(2, len(sandbox.downloads()), msg=self.describe(retried))
                self.assertTrue((sandbox.prefix / "lib/libdave.so").exists())
                self.assertTrue(sandbox.pkg_config_file.exists())

    def test_existing_install_is_reused_only_when_pinned_version_and_library_are_present(self) -> None:
        cases = (
            ("pinned version with shared object", PINNED_RELEASE_TAG, "libdave.so", False),
            ("pinned version with dylib", PINNED_RELEASE_TAG, "libdave.dylib", False),
            ("older version", "v1.0.0/cpp", "libdave.so", True),
            ("pinned version without library", PINNED_RELEASE_TAG, None, True),
        )
        for name, version, library, reinstall_expected in cases:
            with self.subTest(name), tempfile.TemporaryDirectory() as tmp:
                sandbox = InstallerSandbox(Path(tmp))
                sandbox.seed_install(version=version, library=library)

                result = sandbox.run()

                self.assertEqual(0, result.returncode, msg=self.describe(result))
                self.assertEqual(
                    reinstall_expected,
                    bool(sandbox.downloads()),
                    msg=self.describe(result),
                )
                if reinstall_expected:
                    self.assertTrue((sandbox.prefix / "lib/libdave.so").exists())
                    self.assertIn(
                        f"Version: {PINNED_RELEASE_TAG}",
                        sandbox.pkg_config_file.read_text(encoding="utf-8"),
                    )

    def test_source_install_that_produces_no_library_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            sandbox = InstallerSandbox(Path(tmp))

            result = sandbox.run(FORCE_BUILD="1")

            self.assertNotEqual(0, result.returncode, msg=self.describe(result))
            self.assertNotIn(SOURCE_SUCCESS_MESSAGE, result.stdout)
            self.assertFalse(sandbox.pkg_config_file.exists())


if __name__ == "__main__":
    unittest.main()

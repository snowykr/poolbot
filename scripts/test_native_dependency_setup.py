"""Regression checks for native libdave provisioning in non-Docker CI paths."""

import hashlib
import os
from pathlib import Path
import re
import subprocess
import tempfile
import textwrap
import unittest

ROOT = Path(__file__).resolve().parents[1]


class NativeDependencySetupTest(unittest.TestCase):
    def read(self, relative: str) -> str:
        return (ROOT / relative).read_text(encoding="utf-8")

    def test_make_deps_installs_libdave_before_go_download(self) -> None:
        makefile = self.read("Makefile")
        self.assertRegex(makefile, r"(?m)^deps:\s+native-deps\b")
        self.assertIn("scripts/install_libdave.sh", makefile)
        self.assertIn("go mod download", makefile)
        self.assertLess(
            makefile.index("scripts/install_libdave.sh"),
            makefile.index("go mod download"),
            "native libdave setup must be wired before Go dependency consumers run",
        )

    def test_make_go_targets_export_libdave_pkg_config_paths(self) -> None:
        makefile = self.read("Makefile")
        self.assertIn("export PKG_CONFIG_PATH", makefile)
        self.assertIn("$(LOCAL_PREFIX)/lib/pkgconfig", makefile)
        self.assertIn("export LD_LIBRARY_PATH", makefile)
        self.assertIn("$(LOCAL_PREFIX)/lib", makefile)

    def test_make_exposes_source_build_audit_target(self) -> None:
        makefile = self.read("Makefile")
        self.assertIn("docker-build-source", makefile.splitlines()[0])
        self.assertRegex(makefile, r"(?m)^docker-build-source:\s*$")
        self.assertIn("LIBDAVE_FORCE_BUILD=1 poolbot", makefile)
        self.assertIn("make docker-build-source", makefile)

    def test_readme_documents_fast_and_source_build_paths(self) -> None:
        readme = self.read("README.md")
        self.assertIn("checksum-pinned prebuilt libdave", readme)
        self.assertIn("Linux x86_64/ARM64", readme)
        self.assertIn("FORCE_BUILD=1", readme)
        self.assertIn("make docker-build-source", readme)
        self.assertIn("docker compose build --build-arg LIBDAVE_FORCE_BUILD=1 poolbot", readme)

    def test_ci_installs_native_toolchain_before_make_deps(self) -> None:
        workflow = self.read(".github/workflows/ci.yml")
        job_bounds = {
            "verify:": (workflow.index("  verify:"), workflow.index("\n  lint:")),
            "lint:": (workflow.index("  lint:"), workflow.index("\n  docker-runtime-qa:")),
        }
        for job_name, (start, end) in job_bounds.items():
            section = workflow[start:end]
            self.assertIn("Install native build dependencies", section, job_name)
            self.assertIn("sudo apt-get install", section, job_name)
            self.assertIn("pkg-config", section, job_name)
            self.assertIn("ninja-build", section, job_name)
            self.assertIn("Download dependencies", section, job_name)
            self.assertLess(
                section.index("Install native build dependencies"),
                section.index("Download dependencies"),
                f"{job_name} must install native toolchain before make deps",
            )

    def test_ci_runs_regression_check_before_dependency_download(self) -> None:
        workflow = self.read(".github/workflows/ci.yml")
        verify_start = workflow.index("  verify:")
        lint_start = workflow.index("  lint:")
        verify_section = workflow[verify_start:lint_start]
        self.assertIn("make native-deps-verify", verify_section)
        self.assertLess(
            verify_section.index("make native-deps-verify"),
            verify_section.index("run: make deps"),
        )

    def test_ci_pins_every_action_to_a_full_commit_sha(self) -> None:
        workflows = sorted((ROOT / ".github/workflows").glob("*.y*ml"))
        self.assertTrue(workflows)
        for workflow in workflows:
            references = re.findall(
                r"(?m)^\s*(?:-\s+)?uses:\s*(\S+)", workflow.read_text(encoding="utf-8")
            )
            self.assertTrue(references, workflow.name)
            for reference in references:
                self.assertRegex(reference, r"@[0-9a-f]{40}$", workflow.name)

    def test_dockerfile_reuses_shared_libdave_installer(self) -> None:
        dockerfile = self.read("Dockerfile")
        self.assertIn("FROM golang:1.26.10-trixie AS builder", dockerfile)
        self.assertIn("FROM debian:trixie-slim", dockerfile)
        self.assertIn("COPY scripts/install_libdave.sh", dockerfile)
        self.assertRegex(dockerfile, re.compile(r"RUN .*scripts/install_libdave\.sh", re.S))
        self.assertIn("ARG LIBDAVE_FORCE_BUILD=", dockerfile)
        self.assertIn("LIBDAVE_LINUX_X64_BORINGSSL_SHA256", dockerfile)
        self.assertIn("LIBDAVE_LINUX_ARM64_BORINGSSL_SHA256", dockerfile)
        self.assertIn('if [ -n "${LIBDAVE_FORCE_BUILD}" ]; then FORCE_BUILD=1', dockerfile)
        self.assertNotIn("\n    FORCE_BUILD=1 \\\n", dockerfile)
        self.assertLess(
            dockerfile.index("scripts/install_libdave.sh"),
            dockerfile.index("go mod download"),
            "Docker build must provision libdave before Go build inputs are consumed",
        )

    def test_dockerfile_installs_pinned_yt_dlp_wheel_with_uv(self) -> None:
        dockerfile = self.read("Dockerfile")
        self.assertIn("ARG YTDLP_PYPI_VERSION=2026.12.6", dockerfile)
        self.assertIn(
            "ARG YTDLP_PYPI_SHA256=68889fa4cd4a5fc89487cd0c53bb7e33ec1ec8213df249604a6a6bb7adde1992",
            dockerfile,
        )
        self.assertIn("ghcr.io/astral-sh/uv:0.13.13", dockerfile)
        self.assertNotIn("python3-pip", dockerfile)
        self.assertIn("yt-dlp==%s --hash=sha256:%s", dockerfile)
        self.assertIn("uv venv /opt/yt-dlp --python /usr/bin/python3", dockerfile)
        self.assertIn("uv pip install --python /opt/yt-dlp/bin/python --no-cache --no-deps --require-hashes", dockerfile)
        self.assertIn("yt-dlp --version", dockerfile)
        self.assertIn("ARG DENO_VERSION=2.9.8", dockerfile)
        self.assertIn(
            "ARG DENO_LINUX_X64_SHA256=e890975bc2549807bbcc0b584ffafda72cc7c93349dd99c80483dd784f6c4609",
            dockerfile,
        )
        self.assertIn(
            "ARG DENO_LINUX_ARM64_SHA256=d49596c20b9788cf8f5d8ddf644103d4bde56ed239753f0bdb92ba9361d51905",
            dockerfile,
        )
        self.assertIn('amd64) DENO_TARGET="x86_64-unknown-linux-gnu"', dockerfile)
        self.assertIn('arm64) DENO_TARGET="aarch64-unknown-linux-gnu"', dockerfile)
        self.assertIn("deno-${DENO_TARGET}.zip", dockerfile)
        self.assertIn("sha256sum -c -", dockerfile)
        self.assertIn("deno --version", dockerfile)
        self.assertNotIn("deno.land/install.sh", dockerfile)
        self.assertNotIn("curl -fsSL https://deno.land", dockerfile)

    def test_dockerfiles_pin_runtime_and_tool_images_by_digest(self) -> None:
        digest_pinned = re.compile(r"^[^@\s]+:[^@\s]+@sha256:[0-9a-f]{64}$")
        for relative in ("Dockerfile", "services/tts-server/Dockerfile"):
            dockerfile = self.read(relative)
            stage_images = re.findall(r"(?m)^FROM\s+(\S+)(?:\s+AS\s+(\S+))?\s*$", dockerfile)
            stage_names = {name for _, name in stage_images if name}
            runtime_image = stage_images[-1][0]
            copied_images = [
                source
                for source in re.findall(r"(?m)^COPY\s+--from=(\S+)", dockerfile)
                if source not in stage_names
            ]
            self.assertTrue(copied_images, relative)
            for image in (runtime_image, *copied_images):
                self.assertRegex(image, digest_pinned, relative)

    def test_dockerfile_installs_ffmpeg_only_in_the_runtime_stage(self) -> None:
        builder_stage, runtime_stage = self.read("Dockerfile").split("\nFROM debian:trixie-slim", 1)
        self.assertNotIn("ffmpeg", builder_stage)
        self.assertIn("ffmpeg", runtime_stage)

    def test_runtime_images_run_as_unprivileged_users(self) -> None:
        for relative in ("Dockerfile", "services/tts-server/Dockerfile"):
            runtime_stage = self.read(relative).rsplit("\nFROM ", 1)[-1]
            users = re.findall(r"(?m)^USER\s+(\S+)", runtime_stage)
            self.assertTrue(users, relative)
            self.assertNotIn(users[-1].split(":")[0], ("root", "0"), relative)
            self.assertLess(runtime_stage.rindex("\nUSER "), runtime_stage.rindex("\nCMD "), relative)

    def test_sidecar_sources_are_root_owned_and_readable_by_the_runtime_user(self) -> None:
        dockerfile = self.read("services/tts-server/Dockerfile")
        copy_sources = "COPY services/tts-server/*.py /app/"
        make_readable = "RUN chmod 0644 /app/*.py"
        runtime_user = "USER 10001:10001"
        self.assertIn("useradd --uid 10001 --gid 10001", dockerfile)
        self.assertNotIn("--chown", dockerfile)
        self.assertLess(dockerfile.index(copy_sources), dockerfile.index(make_readable))
        self.assertLess(dockerfile.index(make_readable), dockerfile.index(runtime_user))

    def test_installer_is_pinned_and_idempotent(self) -> None:
        installer = self.read("scripts/install_libdave.sh")
        self.assertIn("GODAVE_INSTALLER_COMMIT", installer)
        self.assertIn("GODAVE_INSTALLER_SHA256", installer)
        self.assertIn("LIBDAVE_COMMIT", installer)
        self.assertIn("pkg-config --exists dave", installer)
        self.assertIn("sha256sum", installer)
        self.assertIn("libdave-Linux-X64-boringssl.zip", installer)
        self.assertIn("libdave-Linux-ARM64-boringssl.zip", installer)
        self.assertIn("Linux:aarch64|Linux:arm64", installer)
        self.assertIn("LIBDAVE_LINUX_ARM64_BORINGSSL_SHA256", installer)

    def test_make_passes_all_prebuilt_libdave_checksums(self) -> None:
        makefile = self.read("Makefile")
        self.assertIn("LIBDAVE_LINUX_X64_BORINGSSL_SHA256 ?=", makefile)
        self.assertIn("LIBDAVE_LINUX_ARM64_BORINGSSL_SHA256 ?=", makefile)
        native_deps_target = makefile[makefile.index("native-deps:") : makefile.index("\n\nnative-deps-verify:")]
        self.assertIn("LIBDAVE_LINUX_X64_BORINGSSL_SHA256=$(LIBDAVE_LINUX_X64_BORINGSSL_SHA256)", native_deps_target)
        self.assertIn("LIBDAVE_LINUX_ARM64_BORINGSSL_SHA256=$(LIBDAVE_LINUX_ARM64_BORINGSSL_SHA256)", native_deps_target)

    def test_installer_uses_composed_cleanup_traps(self) -> None:
        installer = self.read("scripts/install_libdave.sh")
        trap_lines = re.findall(r"(?m)^\s*trap\b.*$", installer)
        self.assertEqual(
            [
                "trap cleanup_on_exit EXIT",
                "trap cleanup_on_int INT",
                "trap cleanup_on_term TERM",
            ],
            trap_lines,
        )
        for artifact in ("$zip_path", "$installer_path", "$source_home"):
            self.assertIn(artifact, installer)
        self.assertNotIn("cleanup_zip", installer)
        self.assertNotIn("cleanup_installer", installer)
        self.assertNotIn("cleanup_source_build", installer)
        self.assertNotIn("trap cleanup_zip EXIT INT TERM", installer)
        self.assertNotIn("trap cleanup_installer EXIT INT TERM", installer)
        self.assertNotIn("trap cleanup_source_build EXIT INT TERM", installer)

    def test_prebuilt_installer_cleans_downloaded_zip(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            local_prefix = tmp_path / "custom-prefix"
            fake_bin = tmp_path / "bin"
            fake_bin.mkdir()

            fake_zip = tmp_path / "fake-libdave-prebuilt.zip"
            fake_zip.write_bytes(b"fake prebuilt libdave archive")
            fake_zip_sha = hashlib.sha256(fake_zip.read_bytes()).hexdigest()

            fake_uname = fake_bin / "uname"
            fake_uname.write_text(
                textwrap.dedent(
                    """\
                    #!/bin/sh
                    case "${1:-}" in
                        -s) printf '%s\n' Linux ;;
                        -m) printf '%s\n' x86_64 ;;
                        *) printf '%s\n' Linux ;;
                    esac
                    """
                ),
                encoding="utf-8",
            )
            fake_uname.chmod(0o755)

            fake_curl = fake_bin / "curl"
            fake_curl.write_text(
                textwrap.dedent(
                    """\
                    #!/bin/sh
                    set -eu
                    output=""
                    while [ "$#" -gt 0 ]; do
                        case "$1" in
                            -o)
                                shift
                                output="$1"
                                ;;
                        esac
                        shift || break
                    done
                    test -n "$output"
                    cp "$FAKE_LIBDAVE_PREBUILT" "$output"
                    """
                ),
                encoding="utf-8",
            )
            fake_curl.chmod(0o755)

            fake_unzip = fake_bin / "unzip"
            fake_unzip.write_text(
                textwrap.dedent(
                    """\
                    #!/bin/sh
                    set -eu
                    member=""
                    dest=""
                    while [ "$#" -gt 0 ]; do
                        case "$1" in
                            -d)
                                shift
                                dest="$1"
                                ;;
                            include/dave/dave.h|lib/libdave.so)
                                member="$1"
                                ;;
                        esac
                        shift || break
                    done
                    test -n "$member"
                    test -n "$dest"
                    mkdir -p "$dest"
                    case "$member" in
                        include/dave/dave.h) touch "$dest/dave.h" ;;
                        lib/libdave.so) touch "$dest/libdave.so" ;;
                    esac
                    """
                ),
                encoding="utf-8",
            )
            fake_unzip.chmod(0o755)

            fake_pkg_config = fake_bin / "pkg-config"
            fake_pkg_config.write_text(
                textwrap.dedent(
                    """\
                    #!/bin/sh
                    set -eu
                    if [ "${1:-}" = "--exists" ] && [ "${2:-}" = "dave" ]; then
                        old_ifs=$IFS
                        IFS=:
                        for dir in ${PKG_CONFIG_PATH:-}; do
                            if [ -f "$dir/dave.pc" ]; then
                                IFS=$old_ifs
                                exit 0
                            fi
                        done
                        IFS=$old_ifs
                    fi
                    exit 1
                    """
                ),
                encoding="utf-8",
            )
            fake_pkg_config.chmod(0o755)

            env = os.environ.copy()
            env.update(
                {
                    "FAKE_LIBDAVE_PREBUILT": str(fake_zip),
                    "HOME": str(tmp_path / "real-home"),
                    "DYLD_LIBRARY_PATH": "",
                    "LD_LIBRARY_PATH": "",
                    "LIBDAVE_LINUX_X64_BORINGSSL_SHA256": fake_zip_sha,
                    "LOCAL_PREFIX": str(local_prefix),
                    "PATH": f"{fake_bin}{os.pathsep}{env['PATH']}",
                    "PKG_CONFIG_PATH": "",
                    "SHELL": "/bin/sh",
                    "TMPDIR": str(tmp_path),
                }
            )

            result = subprocess.run(
                ["sh", "scripts/install_libdave.sh"],
                cwd=ROOT,
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )

            self.assertEqual(
                0,
                result.returncode,
                msg=f"stdout={result.stdout!r}\nstderr={result.stderr!r}",
            )
            self.assertTrue((local_prefix / "include/dave.h").exists())
            self.assertTrue((local_prefix / "lib/libdave.so").exists())
            self.assertTrue((local_prefix / "lib/pkgconfig/dave.pc").exists())
            self.assertFalse(list(tmp_path.glob("libdave_prebuilt.*.zip")))

    def test_prebuilt_installer_retries_transient_release_download_failure(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            local_prefix = tmp_path / "custom-prefix"
            fake_bin = tmp_path / "bin"
            fake_bin.mkdir()

            fake_zip = tmp_path / "fake-libdave-prebuilt.zip"
            fake_zip.write_bytes(b"fake prebuilt libdave archive")
            fake_zip_sha = hashlib.sha256(fake_zip.read_bytes()).hexdigest()
            attempts_file = tmp_path / "curl-attempts"

            fake_uname = fake_bin / "uname"
            fake_uname.write_text(
                textwrap.dedent(
                    """\
                    #!/bin/sh
                    case "${1:-}" in
                        -s) printf '%s\n' Linux ;;
                        -m) printf '%s\n' x86_64 ;;
                        *) printf '%s\n' Linux ;;
                    esac
                    """
                ),
                encoding="utf-8",
            )
            fake_uname.chmod(0o755)

            fake_curl = fake_bin / "curl"
            fake_curl.write_text(
                textwrap.dedent(
                    """\
                    #!/bin/sh
                    set -eu
                    output=""
                    url=""
                    while [ "$#" -gt 0 ]; do
                        case "$1" in
                            -o)
                                shift
                                output="$1"
                                ;;
                            http://*|https://*)
                                url="$1"
                                ;;
                        esac
                        shift || break
                    done
                    test -n "$output"
                    test -n "$url"
                    case "$url" in
                        *libdave-Linux-X64-boringssl.zip)
                            attempts=0
                            if [ -f "$FAKE_CURL_ATTEMPTS" ]; then
                                attempts="$(cat "$FAKE_CURL_ATTEMPTS")"
                            fi
                            attempts=$((attempts + 1))
                            printf '%s\n' "$attempts" > "$FAKE_CURL_ATTEMPTS"
                            if [ "$attempts" -eq 1 ]; then
                                exit 56
                            fi
                            cp "$FAKE_LIBDAVE_PREBUILT" "$output"
                            ;;
                        *)
                            exit 44
                            ;;
                    esac
                    """
                ),
                encoding="utf-8",
            )
            fake_curl.chmod(0o755)

            fake_unzip = fake_bin / "unzip"
            fake_unzip.write_text(
                textwrap.dedent(
                    """\
                    #!/bin/sh
                    set -eu
                    member=""
                    dest=""
                    while [ "$#" -gt 0 ]; do
                        case "$1" in
                            -d)
                                shift
                                dest="$1"
                                ;;
                            include/dave/dave.h|lib/libdave.so)
                                member="$1"
                                ;;
                        esac
                        shift || break
                    done
                    test -n "$member"
                    test -n "$dest"
                    mkdir -p "$dest"
                    case "$member" in
                        include/dave/dave.h) touch "$dest/dave.h" ;;
                        lib/libdave.so) touch "$dest/libdave.so" ;;
                    esac
                    """
                ),
                encoding="utf-8",
            )
            fake_unzip.chmod(0o755)

            fake_pkg_config = fake_bin / "pkg-config"
            fake_pkg_config.write_text(
                textwrap.dedent(
                    """\
                    #!/bin/sh
                    set -eu
                    if [ "${1:-}" = "--exists" ] && [ "${2:-}" = "dave" ]; then
                        old_ifs=$IFS
                        IFS=:
                        for dir in ${PKG_CONFIG_PATH:-}; do
                            if [ -f "$dir/dave.pc" ]; then
                                IFS=$old_ifs
                                exit 0
                            fi
                        done
                        IFS=$old_ifs
                    fi
                    exit 1
                    """
                ),
                encoding="utf-8",
            )
            fake_pkg_config.chmod(0o755)

            env = os.environ.copy()
            env.update(
                {
                    "FAKE_CURL_ATTEMPTS": str(attempts_file),
                    "FAKE_LIBDAVE_PREBUILT": str(fake_zip),
                    "HOME": str(tmp_path / "real-home"),
                    "DYLD_LIBRARY_PATH": "",
                    "DOWNLOAD_RETRY_DELAY": "0",
                    "LD_LIBRARY_PATH": "",
                    "LIBDAVE_LINUX_X64_BORINGSSL_SHA256": fake_zip_sha,
                    "LOCAL_PREFIX": str(local_prefix),
                    "PATH": f"{fake_bin}{os.pathsep}{env['PATH']}",
                    "PKG_CONFIG_PATH": "",
                    "SHELL": "/bin/sh",
                    "TMPDIR": str(tmp_path),
                }
            )

            result = subprocess.run(
                ["sh", "scripts/install_libdave.sh"],
                cwd=ROOT,
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )

            attempts = int(attempts_file.read_text(encoding="utf-8").strip())
            self.assertEqual(
                0,
                result.returncode,
                msg=f"stdout={result.stdout!r}\nstderr={result.stderr!r}",
            )
            self.assertGreaterEqual(attempts, 2)
            self.assertTrue((local_prefix / "include/dave.h").exists())
            self.assertTrue((local_prefix / "lib/libdave.so").exists())

    def test_source_installer_honors_custom_local_prefix(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            local_prefix = tmp_path / "custom-prefix"
            fake_bin = tmp_path / "bin"
            fake_bin.mkdir()

            fake_installer = tmp_path / "fake-libdave-install.sh"
            fake_installer.write_text(
                textwrap.dedent(
                    """\
                    #!/bin/sh
                    set -eu
                    mkdir -p "$HOME/.local/lib/pkgconfig" "$HOME/.local/lib" "$HOME/.local/include"
                    cat > "$HOME/.local/lib/pkgconfig/dave.pc" <<EOF_PC
                    prefix=$HOME/.local
                    exec_prefix=\\${prefix}
                    libdir=\\${exec_prefix}/lib
                    includedir=\\${prefix}/include
                    Name: dave
                    Description: fake libdave
                    Version: $1
                    Libs: -L\\${libdir} -ldave
                    Cflags: -I\\${includedir}
                    EOF_PC
                    touch "$HOME/.local/lib/libdave.so" "$HOME/.local/include/dave.h"
                    """
                ),
                encoding="utf-8",
            )
            fake_installer.chmod(0o755)
            fake_installer_sha = hashlib.sha256(fake_installer.read_bytes()).hexdigest()

            fake_curl = fake_bin / "curl"
            fake_curl.write_text(
                textwrap.dedent(
                    """\
                    #!/bin/sh
                    set -eu
                    output=""
                    while [ "$#" -gt 0 ]; do
                        case "$1" in
                            -o)
                                shift
                                output="$1"
                                ;;
                        esac
                        shift || break
                    done
                    test -n "$output"
                    cp "$FAKE_LIBDAVE_INSTALLER" "$output"
                    """
                ),
                encoding="utf-8",
            )
            fake_curl.chmod(0o755)

            env = os.environ.copy()
            env.update(
                {
                    "FAKE_LIBDAVE_INSTALLER": str(fake_installer),
                    "FORCE_BUILD": "1",
                    "GODAVE_INSTALLER_COMMIT": "fake-installer-commit",
                    "GODAVE_INSTALLER_SHA256": fake_installer_sha,
                    "HOME": str(tmp_path / "real-home"),
                    "LOCAL_PREFIX": str(local_prefix),
                    "PATH": f"{fake_bin}{os.pathsep}{env['PATH']}",
                    "SHELL": "/bin/sh",
                    "TMPDIR": str(tmp_path),
                }
            )

            result = subprocess.run(
                ["sh", "scripts/install_libdave.sh"],
                cwd=ROOT,
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )

            self.assertEqual(
                0,
                result.returncode,
                msg=f"stdout={result.stdout!r}\nstderr={result.stderr!r}",
            )
            pkg_config = local_prefix / "lib/pkgconfig/dave.pc"
            self.assertTrue(pkg_config.exists())
            self.assertIn(f"prefix={local_prefix}", pkg_config.read_text(encoding="utf-8"))
            self.assertFalse((tmp_path / "real-home/.local/lib/pkgconfig/dave.pc").exists())
            self.assertFalse(list(tmp_path.glob("libdave_install.*")))
            self.assertFalse(list(tmp_path.glob("libdave_home.*")))


if __name__ == "__main__":
    unittest.main()

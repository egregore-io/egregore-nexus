#!/usr/bin/env python3
"""Maintain the stable ~/.local/share/nexus/current/nexus link across select/restore and warn on shadowed PATH binaries."""
import argparse
import contextlib
import hashlib
import os
from pathlib import Path
import stat
import sys
import tempfile

CURRENT_REL_DIR = Path(".local/share/nexus/current")
CORE_RUNTIME_REL_DIR = Path(".local/share/nexus/core-runtime")
LINK_NAME = "nexus"


def sha256_file(path: Path) -> str:
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"Expected a regular file at {path}")
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(65536)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def current_link_paths(account: Path) -> tuple[Path, Path]:
    current_dir = account / CURRENT_REL_DIR
    return current_dir, current_dir / LINK_NAME


def validate_target_binary(account: Path, target_binary: Path, expected_sha256: str | None = None) -> Path:
    core_root = (account / CORE_RUNTIME_REL_DIR).resolve()
    if target_binary.is_symlink() or not target_binary.is_file():
        raise ValueError(f"Target nexus binary must be a regular file: {target_binary}")
    resolved = target_binary.resolve()
    if resolved.name != LINK_NAME:
        raise ValueError(f"Target nexus binary must be named '{LINK_NAME}': {resolved}")
    try:
        resolved.relative_to(core_root)
    except ValueError as err:
        raise ValueError(
            f"Target nexus binary {resolved} must live under {core_root}"
        ) from err
    if not os.access(resolved, os.X_OK):
        raise ValueError(f"Target nexus binary is not executable: {resolved}")
    if expected_sha256 is not None:
        actual = sha256_file(resolved)
        if actual != expected_sha256:
            raise ValueError(
                f"Target nexus binary SHA-256 mismatch at {resolved}: expected {expected_sha256}, got {actual}"
            )
    return resolved


def ensure_owned_current_dir(account: Path) -> tuple[Path, Path]:
    current_dir, current_link = current_link_paths(account)
    if current_dir.is_symlink():
        raise ValueError(f"Refusing to write through symlinked current directory: {current_dir}")
    if current_dir.exists() and not current_dir.is_dir():
        raise ValueError(f"Expected a directory at {current_dir}")
    if not current_dir.exists():
        current_dir.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
        current_dir.mkdir(mode=0o755, exist_ok=True)
    st = current_dir.lstat()
    if not stat.S_ISDIR(st.st_mode) or st.st_uid != os.getuid():
        raise ValueError(f"Current directory must be owned by current user: {current_dir}")
    if current_link.exists() and not current_link.is_symlink():
        raise ValueError(f"Refusing to clobber non-symlink at {current_link}")
    return current_dir, current_link


def swap_symlink_atomic(link_path: Path, target: Path) -> None:
    parent = link_path.parent
    tmp_name = None
    try:
        fd, raw_tmp = tempfile.mkstemp(prefix=".nexus-current-", dir=parent)
        os.close(fd)
        tmp_name = Path(raw_tmp)
        tmp_name.unlink()
        os.symlink(str(target), tmp_name)
        os.replace(tmp_name, link_path)
        tmp_name = None
    finally:
        if tmp_name is not None:
            tmp_name.unlink(missing_ok=True)


def set_current_link(account: Path, target_binary: Path, expected_sha256: str | None = None) -> Path:
    resolved_target = validate_target_binary(account, target_binary, expected_sha256)
    _, current_link = ensure_owned_current_dir(account)
    swap_symlink_atomic(current_link, resolved_target)
    return current_link


def verify_current_link(account: Path, target_binary: Path, expected_sha256: str | None = None) -> Path:
    resolved_target = validate_target_binary(account, target_binary, expected_sha256)
    _, current_link = current_link_paths(account)
    if not current_link.is_symlink():
        raise ValueError(f"Expected symlink at {current_link}")
    actual_target = Path(os.readlink(current_link))
    if actual_target != resolved_target:
        raise ValueError(
            f"Stable current link mismatch at {current_link}: points to {actual_target}, expected {resolved_target}"
        )
    return current_link


@contextlib.contextmanager
def atomic_current_link(account: Path, target_binary: Path, expected_sha256: str | None = None):
    """Transactionally move ~/.local/share/nexus/current/nexus and restore prior symlink on error."""
    resolved_target = validate_target_binary(account, target_binary, expected_sha256)
    _, current_link = ensure_owned_current_dir(account)
    had_prior = current_link.is_symlink()
    prior_target = Path(os.readlink(current_link)) if had_prior else None
    swap_symlink_atomic(current_link, resolved_target)
    try:
        yield current_link
    except BaseException:
        if had_prior and prior_target is not None:
            swap_symlink_atomic(current_link, prior_target)
        else:
            current_link.unlink(missing_ok=True)
        raise


def runtime_cli_paths(account: Path) -> tuple[Path, Path]:
    return account / CURRENT_REL_DIR, account / ".local/bin/nexus"


def check_runtime_cli_paths(account: Path) -> tuple[Path, Path]:
    current, shim = runtime_cli_paths(account)
    for link in (current, shim):
        parent = link.parent
        if parent.is_symlink():
            raise ValueError(f"Refusing to write through symlinked directory: {parent}")
        if parent.exists():
            metadata = parent.lstat()
            if not stat.S_ISDIR(metadata.st_mode) or metadata.st_uid != os.getuid():
                raise ValueError(f"Expected an owned CLI link directory at {parent}")
        if link.exists() and not link.is_symlink():
            raise ValueError(f"Refusing to replace a non-symlink at {link}")
    return current, shim


@contextlib.contextmanager
def atomic_symlink(link: Path, target: Path):
    previous = link.readlink() if link.is_symlink() else None
    swap_symlink_atomic(link, target)
    try:
        yield
    except BaseException:
        if not link.is_symlink() or link.readlink() != target:
            raise ValueError(f"CLI link changed during release selection: {link}")
        if previous is None:
            link.unlink()
        else:
            swap_symlink_atomic(link, previous)
        raise


@contextlib.contextmanager
def atomic_runtime_cli(account: Path, target_binary: Path, expected_sha256: str):
    """Select the dated runtime and the PATH shim under the caller's release lock."""
    target = validate_target_binary(account, target_binary, expected_sha256)
    current, shim = check_runtime_cli_paths(account)
    for link in (current, shim):
        link.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
    with atomic_symlink(current, target.parent), atomic_symlink(shim, current / LINK_NAME):
        yield


def verify_runtime_cli(account: Path, target_binary: Path, expected_sha256: str) -> Path:
    target = validate_target_binary(account, target_binary, expected_sha256)
    current, shim = check_runtime_cli_paths(account)
    for link, expected in ((current, target.parent), (shim, current / LINK_NAME)):
        if not link.is_symlink() or link.readlink() != expected:
            raise ValueError(f"Expected {link} to point to {expected}")
    if shim.resolve(strict=True) != target:
        raise ValueError(f"Stable CLI resolves to an unexpected executable: {shim}")
    return shim


def inspect_path_for_nexus(account: Path, path_value: str | None = None) -> dict:
    raw_path = os.environ.get("PATH", "") if path_value is None else path_value
    current_dir, current_link = current_link_paths(account)
    current_dir_str = str(current_dir)
    core_root = account / CORE_RUNTIME_REL_DIR
    try:
        current_real = str(current_link.resolve()) if current_link.exists() else None
    except OSError:
        current_real = None

    on_path = False
    dated_runtime_pins = []
    preceding = []
    trailing = []
    seen_dirs = set()
    seen_reals = set()

    for raw_entry in raw_path.split(os.pathsep):
        trimmed = raw_entry.strip().rstrip("/")
        if not trimmed:
            continue
        if trimmed == current_dir_str:
            on_path = True
            continue
        if trimmed in seen_dirs:
            continue
        seen_dirs.add(trimmed)

        entry_path = Path(trimmed)
        try:
            entry_path.relative_to(core_root)
            dated_runtime_pins.append(trimmed)
        except ValueError:
            pass

        candidate = entry_path / LINK_NAME
        try:
            if not candidate.is_file() or not os.access(candidate, os.X_OK):
                continue
            real = str(candidate.resolve())
        except OSError:
            continue

        if current_real is not None and real == current_real:
            continue
        if real in seen_reals:
            continue
        seen_reals.add(real)
        if on_path:
            trailing.append(str(candidate))
        else:
            preceding.append(str(candidate))

    return {
        "current_dir": current_dir_str,
        "current_link": str(current_link),
        "on_path": on_path,
        "dated_runtime_pins": dated_runtime_pins,
        "preceding": preceding,
        "trailing": trailing,
    }


def format_path_warnings(report: dict) -> str | None:
    lines = []
    current_dir = report["current_dir"]
    if not report["on_path"]:
        lines.append(
            f"Warning: stable Nexus CLI directory is not on PATH: {current_dir}\n"
            f"  Add `export PATH=\"$HOME/.local/share/nexus/current:$PATH\"` to your shell profile."
        )
    if report["dated_runtime_pins"]:
        pins = "\n".join(f"  {p}" for p in report["dated_runtime_pins"])
        lines.append(
            "Warning: PATH pins dated core-runtime directory(ies) that go stale on upgrade:\n"
            f"{pins}\n"
            f"  Replace them with {current_dir}."
        )
    if report["preceding"]:
        items = "\n".join(f"  {p}" for p in report["preceding"])
        lines.append(
            f"Warning: another `nexus` binary appears ahead of {current_dir} on PATH and shadows the active release:\n"
            f"{items}"
        )
    if report["trailing"]:
        items = "\n".join(f"  {p}" for p in report["trailing"])
        lines.append(
            f"Warning: older or duplicate `nexus` binaries remain shadowed behind {current_dir} on PATH:\n"
            f"{items}"
        )
    if not lines:
        return None
    lines.append(
        "Note: inspect `which -a nexus` and remove/reorder stale installs only if desired (nothing was deleted automatically)."
    )
    return "\n\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "action",
        choices=("select", "restore", "verify", "check-path"),
    )
    parser.add_argument("--account", default=str(Path.home()), help="Owner home directory")
    parser.add_argument("--target", help="Target core-runtime/<stage>/nexus binary path")
    parser.add_argument("--sha256", help="Expected SHA-256 hex digest of target binary")
    parser.add_argument("--path-env", default=None, help="Override PATH value for check-path")
    args = parser.parse_args(argv)

    account = Path(args.account)
    if args.action in ("select", "restore"):
        if not args.target:
            parser.error(f"{args.action} requires --target")
        link = set_current_link(account, Path(args.target), args.sha256)
        print(f"current_link={link} -> {os.readlink(link)}")
        warning = format_path_warnings(inspect_path_for_nexus(account, args.path_env))
        if warning:
            print(warning, file=sys.stderr)
        return 0
    if args.action == "verify":
        if not args.target:
            parser.error("verify requires --target")
        link = verify_current_link(account, Path(args.target), args.sha256)
        print(f"current_link_ok={link} -> {os.readlink(link)}")
        return 0
    if args.action == "check-path":
        warning = format_path_warnings(inspect_path_for_nexus(account, args.path_env))
        if warning:
            print(warning)
        return 0
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError) as exc:
        sys.exit(f"error: {exc}")

#!/usr/bin/env bash
# Sealed-container agent lifecycle matrix verifier for a packaged Nexus stage.
# Runs offline (--network none) in a throwaway Docker container; never touches ~/.nexus or host port 4100.

set -euo pipefail

STAGE_DIR=""
BASELINE_STAGE_DIR=""
INSTALLER=""
LENS_PKG=""
FILTER=""
INCLUDE_NEXT=0
IMAGE="${NEXUS_MATRIX_IMAGE:-node:24-bookworm}"
TIMEOUT_SECS="${NEXUS_MATRIX_TIMEOUT:-900}"

usage() {
  cat <<'EOF'
Usage: nexus-agent-matrix.sh --stage <path> [--baseline-stage <path>] [--installer <path>] [--lens-pkg <path>] [--filter <case>] [--timeout <secs>]

Required:
  --stage <path>           Path to packaged Nexus stage directory (no default)

Optional:
  --baseline-stage <path>  Path to older packaged Nexus stage for install-over-running (defaults to --stage)
  --installer <path>       Path to install-nexus-*.sh (auto-discovered beside --stage if omitted)
  --lens-pkg <path>        Path to packaged nexus-lens-*.tar.gz plugin tarball (enables bridge-chat-no-gateway case)
  --filter <case>          Run only one matrix case (e.g. agy-headless-silent-hub)
  --timeout <secs>         Container wall-clock timeout in seconds (default: 900)
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --stage)          STAGE_DIR="${2:-}"; shift 2 ;;
    --baseline-stage) BASELINE_STAGE_DIR="${2:-}"; shift 2 ;;
    --installer)      INSTALLER="${2:-}"; shift 2 ;;
    --lens-pkg)       LENS_PKG="${2:-}"; shift 2 ;;
    --filter)         FILTER="${2:-}"; shift 2 ;;
    --include-next)   INCLUDE_NEXT=1; shift ;;
    --timeout)        TIMEOUT_SECS="${2:-}"; shift 2 ;;
    -h|--help)        usage; exit 0 ;;
    *) echo "ERROR: unknown argument: $1" >&2; usage >&2; exit 2 ;;
  esac
done

if [[ -z "$STAGE_DIR" || ! -d "$STAGE_DIR" ]]; then
  echo "ERROR: --stage <dir> is required and must exist." >&2
  exit 2
fi

if [[ -d "${HOME:-}/.nexus" ]]; then
  echo "ERROR: refusing to run agent matrix on a machine with an existing ~/.nexus (${HOME}/.nexus)" >&2
  exit 2
fi

if command -v systemctl >/dev/null 2>&1; then
  svc_state="$(systemctl --user is-active nexus-daemon.service 2>/dev/null || true)"
  if [[ "$svc_state" == "active" || "$svc_state" == "activating" || "$svc_state" == "reloading" ]]; then
    echo "ERROR: refusing to run agent matrix while nexus-daemon.service is ${svc_state}" >&2
    exit 2
  fi
fi

STAGE_DIR="$(realpath "$STAGE_DIR")"
case "$STAGE_DIR" in
  "$HOME/.nexus"|"$HOME/.nexus/"*)
    echo "ERROR: refusing to mount live ~/.nexus" >&2
    exit 2
    ;;
esac

if [[ -z "$INSTALLER" ]]; then
  stage_base="$(basename -- "$STAGE_DIR")"
  stage_parent="$(dirname -- "$STAGE_DIR")"
  if [[ "$stage_base" == stage-* ]]; then
    candidate="${stage_parent}/install-nexus-${stage_base#stage-}.sh"
    if [[ -f "$candidate" ]]; then
      INSTALLER="$candidate"
    fi
  fi
fi

if [[ -n "$BASELINE_STAGE_DIR" ]]; then
  if [[ ! -d "$BASELINE_STAGE_DIR" ]]; then
    echo "ERROR: --baseline-stage not found: $BASELINE_STAGE_DIR" >&2
    exit 2
  fi
  BASELINE_STAGE_DIR="$(realpath "$BASELINE_STAGE_DIR")"
  case "$BASELINE_STAGE_DIR" in
    "$HOME/.nexus"|"$HOME/.nexus/"*)
      echo "ERROR: refusing to mount live ~/.nexus" >&2
      exit 2
      ;;
  esac
fi

if [[ -n "$INSTALLER" ]]; then
  if [[ ! -f "$INSTALLER" ]]; then
    echo "ERROR: --installer not found: $INSTALLER" >&2
    exit 2
  fi
  INSTALLER="$(realpath "$INSTALLER")"
fi

if [[ -n "$LENS_PKG" ]]; then
  if [[ ! -f "$LENS_PKG" ]]; then
    echo "ERROR: --lens-pkg not found: $LENS_PKG" >&2
    exit 2
  fi
  LENS_PKG="$(realpath "$LENS_PKG")"
  case "$LENS_PKG" in
    "$HOME/.nexus"|"$HOME/.nexus/"*)
      echo "ERROR: refusing to mount live ~/.nexus" >&2
      exit 2
      ;;
  esac
fi

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
MATRIX_DIR="${SCRIPT_DIR}/agent-matrix"

CONTAINER_NAME="nexus-agent-matrix-$$"
cleanup() {
  docker rm -f "$CONTAINER_NAME" >/dev/null 2>&1 || true
}
trap cleanup EXIT

DOCKER_ARGS=(
  run --rm --init
  --name "$CONTAINER_NAME"
  --network none
  --memory 3g
  --cpus 2
  -e HOME=/work
  -e NEXUS_HOME=/work/h
  -e NEXUS_STAGE=/opt/nexus
  -e NODE_NO_WARNINGS=1
  -e "NEXUS_MATRIX_HARNESSES=${NEXUS_MATRIX_HARNESSES:-}"
  -e "NEXUS_MATRIX_SOAK_CYCLES=${NEXUS_MATRIX_SOAK_CYCLES:-}"
  -v "${STAGE_DIR}:/opt/nexus:ro"
  -v "${MATRIX_DIR}:/opt/matrix:ro"
)

if [[ -n "$BASELINE_STAGE_DIR" ]]; then
  DOCKER_ARGS+=(-v "${BASELINE_STAGE_DIR}:/opt/baseline:ro" -e NEXUS_BASELINE_STAGE=/opt/baseline)
fi

if [[ -n "$INSTALLER" ]]; then
  DOCKER_ARGS+=(-v "${INSTALLER}:/opt/installer.sh:ro")
fi

INNER_ARGS=()
if [[ -n "$LENS_PKG" ]]; then
  DOCKER_ARGS+=(-v "${LENS_PKG}:/opt/nexus-lens.tar.gz:ro")
  if [[ -f "${LENS_PKG}.sha256" ]]; then
    DOCKER_ARGS+=(-v "${LENS_PKG}.sha256:/opt/nexus-lens.tar.gz.sha256:ro")
  fi
  INNER_ARGS+=(--lens-pkg /opt/nexus-lens.tar.gz)
fi
if [[ -n "$FILTER" ]]; then
  INNER_ARGS+=(--filter "$FILTER")
fi
if [[ "$INCLUDE_NEXT" == "1" ]]; then
  INNER_ARGS+=(--include-next)
fi

exec ionice -c3 nice docker "${DOCKER_ARGS[@]}" "$IMAGE" \
  timeout "$TIMEOUT_SECS" bash -c '
    set -euo pipefail
    [ -s /etc/machine-id ] || head -c16 /dev/urandom | od -An -tx1 | tr -d " \n" >/etc/machine-id
    mkdir -p /work/h && chmod 700 /work/h
    exec /usr/local/bin/node /opt/matrix/run-matrix.mjs "$@"
  ' -- "${INNER_ARGS[@]}"

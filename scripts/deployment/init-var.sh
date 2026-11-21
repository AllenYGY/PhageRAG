#!/bin/sh
set -eu

var_root="${LGP_VAR_ROOT:-/app/var}"
legacy_root="${LGP_LEGACY_VAR_ROOT:-/legacy}"
runtime_uid="${LGP_RUNTIME_UID:-10001}"
runtime_gid="${LGP_RUNTIME_GID:-10001}"
owner="${runtime_uid}:${runtime_gid}"
owner_marker="${var_root}/.runtime-owner"
legacy_marker="${var_root}/.legacy-var-imported"
legacy_importing="${var_root}/.legacy-var-importing"

case "${runtime_uid}" in
  ''|*[!0-9]*)
    echo "LGP_RUNTIME_UID must be numeric" >&2
    exit 1
    ;;
esac
case "${runtime_gid}" in
  ''|*[!0-9]*)
    echo "LGP_RUNTIME_GID must be numeric" >&2
    exit 1
    ;;
esac

mkdir -p "${var_root}"

# A new named volume starts empty. Copy an existing bind-mounted var tree once
# so migrating from the pre-volume deployment is non-destructive.
if [ ! -e "${legacy_marker}" ]; then
  if [ -e "${legacy_importing}" ]; then
    # A previous copy failed after writing this marker. Re-run cp over the
    # partial tree so the retry completes instead of accepting partial state.
    cp -a "${legacy_root}/." "${var_root}/"
    mv "${legacy_importing}" "${legacy_marker}"
  else
    volume_entry=""
    for entry in "${var_root}"/* "${var_root}"/.[!.]* "${var_root}"/..?*; do
      if [ ! -e "${entry}" ]; then
        continue
      fi
      case "$(basename "${entry}")" in
        .runtime-owner|.legacy-var-imported|.legacy-var-importing) continue ;;
      esac
      volume_entry="${entry}"
      break
    done
    legacy_entry=""
    if [ -d "${legacy_root}" ]; then
      for entry in "${legacy_root}"/* "${legacy_root}"/.[!.]* \
        "${legacy_root}"/..?*; do
        if [ -e "${entry}" ]; then
          legacy_entry="${entry}"
          break
        fi
      done
    fi
    if [ -z "${volume_entry}" ] && [ -n "${legacy_entry}" ]; then
      : > "${legacy_importing}"
      cp -a "${legacy_root}/." "${var_root}/"
      mv "${legacy_importing}" "${legacy_marker}"
    else
      : > "${legacy_marker}"
    fi
  fi
fi

for relative_dir in \
  lake \
  analytics \
  graph-build \
  graph-build/neo4j-import \
  rebuild \
  recovery-import \
  backups \
  evaluation; do
  mkdir -p "${var_root}/${relative_dir}"
done

previous_owner=""
if [ -f "${owner_marker}" ]; then
  previous_owner="$(cat "${owner_marker}")"
fi
if [ "${previous_owner}" != "${owner}" ]; then
  chown -R "${owner}" "${var_root}"
fi

# mkdir may have created new root-owned directories after the ownership marker
# was established, so always normalize the stable roots and their marker.
for relative_dir in \
  lake \
  analytics \
  graph-build \
  graph-build/neo4j-import \
  rebuild \
  recovery-import \
  backups \
  evaluation; do
  chown "${owner}" "${var_root}/${relative_dir}"
done
chown "${owner}" "${var_root}"
if [ "${previous_owner}" != "${owner}" ]; then
  printf '%s\n' "${owner}" > "${owner_marker}.tmp"
  chown "${owner}" "${owner_marker}.tmp"
  chmod 0644 "${owner_marker}.tmp"
  mv "${owner_marker}.tmp" "${owner_marker}"
fi
chown "${owner}" "${legacy_marker}"
chmod 0644 "${legacy_marker}"

echo "initialized ${var_root} for ${owner}"

#!/bin/sh
# Select local development or public VM HTTPS. Caddy remains the only listener.
set -eu

invalid() {
	echo "VM_PUBLIC_IP must be a public IP address without a scheme, port, or brackets" >&2
	exit 1
}

if [ -n "${VM_PUBLIC_IP:-}" ]; then
	case "$VM_PUBLIC_IP" in
		*:*)
			case "$VM_PUBLIC_IP" in
				*[!0-9a-fA-F:.]*) invalid ;;
			esac
			VM_TLS_HOST="[$VM_PUBLIC_IP]"
			;;
		*[!0-9.]*) invalid ;;
		*) VM_TLS_HOST="$VM_PUBLIC_IP" ;;
	esac
	if [ -z "${TOMATO_ADMIN_TOKEN:-}" ]; then
		echo "TOMATO_ADMIN_TOKEN is required on the public VM" >&2
		exit 1
	fi
	export VM_TLS_HOST
	exec caddy run --config /etc/caddy/Caddyfile.vm --adapter caddyfile
fi

case "${PUBLIC_ORIGIN:-}" in
	https://*)
		echo "VM_PUBLIC_IP is required when PUBLIC_ORIGIN uses HTTPS; refusing to start local HTTP mode" >&2
		exit 1
		;;
esac
exec caddy run --config /etc/caddy/Caddyfile --adapter caddyfile

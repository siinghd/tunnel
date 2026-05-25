#!/bin/sh
# htunnel installer — one-liner: curl -fsSL https://tunnel.hsingh.app/install.sh | sh
set -e

REPO="https://tunnel.hsingh.app/dl"
INSTALL_DIR="${HTUNNEL_INSTALL_DIR:-/usr/local/bin}"

# Detect OS/arch
OS=$(uname -s | tr '[:upper:]' '[:lower:]')
ARCH=$(uname -m)

case "$ARCH" in
    x86_64|amd64) ARCH="amd64" ;;
    aarch64|arm64) ARCH="arm64" ;;
    *) echo "Unsupported architecture: $ARCH"; exit 1 ;;
esac

case "$OS" in
    linux)  BIN="htunnel-linux-${ARCH}" ;;
    darwin) BIN="htunnel-darwin-${ARCH}" ;;
    *)      echo "Unsupported OS: $OS"; exit 1 ;;
esac

echo "  Installing htunnel (${OS}/${ARCH})..."
echo ""

TMPFILE=$(mktemp)
trap 'rm -f "$TMPFILE"' EXIT

# Download
HTTP_CODE=$(curl -fsSL -w '%{http_code}' -o "$TMPFILE" "${REPO}/${BIN}" 2>/dev/null) || true

if [ "$HTTP_CODE" != "200" ] || [ ! -s "$TMPFILE" ]; then
    echo "  Download failed (HTTP ${HTTP_CODE}). URL: ${REPO}/${BIN}"
    exit 1
fi

chmod +x "$TMPFILE"

# Install
if [ -w "$INSTALL_DIR" ]; then
    mv "$TMPFILE" "${INSTALL_DIR}/htunnel"
else
    echo "  Need sudo to install to ${INSTALL_DIR}"
    sudo mv "$TMPFILE" "${INSTALL_DIR}/htunnel"
fi

echo "  htunnel installed to ${INSTALL_DIR}/htunnel"
echo ""
echo "  Usage:"
echo "    htunnel <port> -s <subdomain> -t <token>"
echo ""
echo "  Example:"
echo "    htunnel 3000 -s myapp -t YOUR_TOKEN"
echo ""
echo "  Your tunnel will be available at https://<subdomain>.hsingh.app"
echo ""

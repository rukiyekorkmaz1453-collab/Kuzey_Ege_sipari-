#!/usr/bin/env bash
cd "$(dirname "$0")"
if command -v node >/dev/null 2>&1; then
  node server.js
elif command -v python3 >/dev/null 2>&1; then
  python3 server.py
else
  echo "HATA: Node.js veya Python 3 bulunamadi."
  exit 1
fi

#!/usr/bin/env bash
# Локальный смоук lanta-cam-proxy: без HA, без docker, без реального LanTa-облака.
# Использование: smoke-lanta.sh [--static] [/path/to/lanta-cam-proxy]
# --static: только синтаксис/AST и проверка версий (без запуска сервера).
# Код возврата 0 = все проверки прошли, 1 = есть FAIL.
set -u

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
STATIC_ONLY=0
ARGS=()
for arg in "$@"; do
  case "$arg" in
    --static) STATIC_ONLY=1 ;;
    *) ARGS+=("$arg") ;;
  esac
done

SRC=${ARGS[0]:-$SCRIPT_DIR/lanta-cam-proxy}
ROOT=$SCRIPT_DIR
PORT=${PORT:-18199}
VENV=${VENV:-/tmp/opencode/venv-lanta}
LOG=/tmp/opencode/smoke-lanta.log
FAILED=0

ok()   { printf 'OK   %s\n' "$1"; }
fail() { printf 'FAIL %s\n' "$1"; FAILED=1; }
skip() { printf 'SKIP %s\n' "$1"; }

[ -f "$SRC/proxy.py" ] || { echo "нет $SRC/proxy.py"; exit 1; }

# 1. Синтаксис и AST Python (без записи __pycache__ в репозиторий)
if python3 - "$SRC/proxy.py" <<'PY'
import ast, sys
path = sys.argv[1]
with open(path, encoding="utf-8") as f:
    src = f.read()
ast.parse(src, path)
compile(src, path, "exec")
PY
then ok "1. AST + compile proxy.py"; else fail "1. AST/compile proxy.py"; fi

# 2. Версия: config.yaml == VERSION в proxy.py == верхний пункт CHANGELOG == документация
CFG_V=$(grep -m1 '^version:' "$SRC/config.yaml" | tr -dc '0-9.')
PY_V=$(grep -m1 '^VERSION = ' "$SRC/proxy.py" | tr -dc '0-9.')
CL_V=$(grep -m1 -oE '^## \[[0-9.]+' "$SRC/CHANGELOG.md" | tr -dc '0-9.')
if [ -n "$CFG_V" ] && [ "$CFG_V" = "$PY_V" ] && [ "$CFG_V" = "$CL_V" ]; then
  ok "2. версия согласована ($CFG_V)"
else
  fail "2. версии расходятся: config.yaml=$CFG_V proxy.py=$PY_V CHANGELOG=$CL_V"
fi

check_doc_version() {
  local file=$1 kind=$2 v=""
  [ -f "$file" ] || return 0
  case "$kind" in
    readme) v=$(grep -m1 -oE 'Версия \*\*[0-9.]+\*\*' "$file" | tr -dc '0-9.') ;;
    docs)   v=$(grep -m1 -oE '\(v[0-9.]+\)' "$file" | tr -dc '0-9.') ;;
    install) v=$(grep -m1 -oE '^# .*v[0-9.]+' "$file" | grep -oE 'v[0-9.]+' | head -1 | tr -dc '0-9.') ;;
  esac
  if [ -n "$v" ] && [ "$v" = "$CFG_V" ]; then
    ok "2. версия в $file ($v)"
  else
    fail "2. версия в $file: '$v' (ожидается $CFG_V)"
  fi
}

check_doc_version "$ROOT/README.md" readme
check_doc_version "$ROOT/DOCS.md" docs
check_doc_version "$ROOT/INSTALL.md" install
if [ "$SRC" != "$ROOT" ]; then
  check_doc_version "$SRC/DOCS.md" docs
  check_doc_version "$SRC/INSTALL.md" install
fi

if [ "$STATIC_ONLY" = 1 ]; then
  echo
  if [ "$FAILED" = 0 ]; then echo "ИТОГ: локальные проверки пройдены"; else echo "ИТОГ: есть FAIL — правка не готова"; fi
  exit "$FAILED"
fi

# 3. Запуск с пустыми опциями + HTTP-эндпоинты
[ -x "$VENV/bin/python" ] || python3 -m venv "$VENV" >/dev/null 2>&1
"$VENV/bin/pip" install -q aiohttp aiomqtt >/dev/null 2>&1 || fail "3a. pip install aiohttp aiomqtt"
mkdir -p /tmp/opencode/lanta-data
cp "$SRC/proxy.py" /tmp/opencode/lanta-smoke.py

( cd /tmp/opencode && PORT=$PORT "$VENV/bin/python" lanta-smoke.py >"$LOG" 2>&1 & echo $! >/tmp/opencode/lanta-smoke.pid )
sleep 6
for u in / /health /go2rtc.yaml /people /archive /auth; do
  code=$(curl -s -m4 -o /dev/null -w '%{http_code}' "http://127.0.0.1:$PORT$u")
  case "$code" in
    200) ok "3. GET $u → 200" ;;
    000) fail "3. GET $u → нет ответа (сервер не поднялся?)" ;;
    *)   fail "3. GET $u → $code" ;;
  esac
done

# 4. В логе не должно быть необработанных исключений
if grep -qE 'Traceback|Unhandled|ERROR' "$LOG"; then
  fail "4. в логе исключения: $(grep -cE 'Traceback|ERROR' "$LOG") строк"
else
  ok "4. лог без Traceback/ERROR"
fi

kill "$(cat /tmp/opencode/lanta-smoke.pid 2>/dev/null)" 2>/dev/null
pkill -f lanta-smoke.py 2>/dev/null
rm -f /tmp/opencode/lanta-smoke.pid

# 5. Что проверить руками на HA (недоступно из LXC 118)
skip "5. деплой на HA 192.168.1.106 и проверка сущностей — только вручную/через HA API"

echo
if [ "$FAILED" = 0 ]; then echo "ИТОГ: локальные проверки пройдены"; else echo "ИТОГ: есть FAIL — правка не готова"; fi
exit "$FAILED"

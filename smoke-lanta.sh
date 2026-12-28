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

# 1. Синтаксис и AST Python (proxy.py + все модули lanta_proxy, без записи __pycache__)
if python3 - "$SRC" <<'PY'
import ast, glob, os, sys
src = sys.argv[1]
paths = [os.path.join(src, "proxy.py")] + sorted(glob.glob(os.path.join(src, "lanta_proxy", "*.py")))
if len(paths) < 2:
    sys.stderr.write("lanta_proxy/*.py не найдены\n")
    raise SystemExit(1)
for path in paths:
    with open(path, encoding="utf-8") as f:
        text = f.read()
    ast.parse(text, path)
    compile(text, path, "exec")
PY
then ok "1. AST + compile proxy.py + lanta_proxy/*.py"; else fail "1. AST/compile proxy.py + lanta_proxy/*.py"; fi

# 1b. Структура пакета lanta_proxy
MISSING_MODULES=""
for m in __init__.py config.py state.py storage.py lanta_api.py media.py events.py mqtt_bridge.py web.py; do
  [ -f "$SRC/lanta_proxy/$m" ] || MISSING_MODULES="$MISSING_MODULES $m"
done
if [ -z "$MISSING_MODULES" ]; then
  ok "1b. структура пакета lanta_proxy (9 модулей)"
else
  fail "1b. в lanta_proxy отсутствуют:$MISSING_MODULES"
fi

# 2. Версия: config.yaml == VERSION в lanta_proxy/__init__.py == верхний пункт CHANGELOG == документация
CFG_V=$(grep -m1 '^version:' "$SRC/config.yaml" | tr -dc '0-9.')
PY_V=$(grep -m1 '^VERSION = ' "$SRC/lanta_proxy/__init__.py" | tr -dc '0-9.')
CL_V=$(grep -m1 -oE '^## \[[0-9.]+' "$SRC/CHANGELOG.md" | tr -dc '0-9.')
if [ -n "$CFG_V" ] && [ "$CFG_V" = "$PY_V" ] && [ "$CFG_V" = "$CL_V" ]; then
  ok "2. версия согласована ($CFG_V)"
else
  fail "2. версии расходятся: config.yaml=$CFG_V lanta_proxy/__init__.py=$PY_V CHANGELOG=$CL_V"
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

# 2b. Воспроизводимость сборки: build.yaml с базовыми образами 3.20
if [ -f "$SRC/build.yaml" ] && \
   grep -q 'ghcr.io/home-assistant/amd64-base:3.20' "$SRC/build.yaml" && \
   grep -q 'ghcr.io/home-assistant/aarch64-base:3.20' "$SRC/build.yaml"; then
  ok "2b. build.yaml (amd64/aarch64 3.20)"
else
  fail "2b. build.yaml отсутствует или не содержит ghcr.io/home-assistant/{amd64,aarch64}-base:3.20"
fi

# 2c. pytest (если установлен)
PYTEST_CMD=""
if python3 -m pytest --version >/dev/null 2>&1; then
  PYTEST_CMD="python3 -m pytest"
elif [ -x "$VENV/bin/python" ] && "$VENV/bin/python" -m pytest --version >/dev/null 2>&1; then
  PYTEST_CMD="$VENV/bin/python -m pytest"
fi
if [ -d "$ROOT/tests" ]; then
  if [ -n "$PYTEST_CMD" ]; then
    if $PYTEST_CMD -q "$ROOT/tests"; then ok "2c. pytest"; else fail "2c. pytest"; fi
  else
    skip "2c. pytest не установлен"
  fi
else
  skip "2c. каталог tests/ отсутствует"
fi

if [ "$STATIC_ONLY" = 1 ]; then
  echo
  if [ "$FAILED" = 0 ]; then echo "ИТОГ: локальные проверки пройдены"; else echo "ИТОГ: есть FAIL — правка не готова"; fi
  exit "$FAILED"
fi

# 3. Запуск с пустыми опциями + HTTP-эндпоинты
[ -x "$VENV/bin/python" ] || python3 -m venv "$VENV" >/dev/null 2>&1
"$VENV/bin/pip" install -q aiohttp aiomqtt >/dev/null 2>&1 || fail "3a. pip install aiohttp aiomqtt"
SMOKE_DATA=/tmp/opencode/lanta-smoke-data
rm -rf "$SMOKE_DATA"
mkdir -p "$SMOKE_DATA"
cp "$SRC/proxy.py" /tmp/opencode/lanta-smoke.py
rm -rf /tmp/opencode/lanta_proxy
cp -r "$SRC/lanta_proxy" /tmp/opencode/lanta_proxy

( cd /tmp/opencode && LANTA_DATA_DIR="$SMOKE_DATA" PORT=$PORT "$VENV/bin/python" lanta-smoke.py >"$LOG" 2>&1 & echo $! >/tmp/opencode/lanta-smoke.pid )
sleep 6
for u in / /health /go2rtc.yaml /auth; do
  code=$(curl -s -m4 -o /dev/null -w '%{http_code}' "http://127.0.0.1:$PORT$u")
  case "$code" in
    200) ok "3. GET $u → 200" ;;
    000) fail "3. GET $u → нет ответа (сервер не поднялся?)" ;;
    *)   fail "3. GET $u → $code" ;;
  esac
done
for u in /people /archive; do
  code=$(curl -s -m4 -o /dev/null -w '%{http_code}' "http://127.0.0.1:$PORT$u")
  case "$code" in
    401) ok "3. GET $u без токена → 401" ;;
    *)   fail "3. GET $u без токена → $code (ожидается 401)" ;;
  esac
done
code=$(curl -s -m4 -o /dev/null -w '%{http_code}' "http://127.0.0.1:$PORT/stream/1/evil.exe")
case "$code" in
  400) ok "3. GET /stream/1/evil.exe (плохое расширение) → 400" ;;
  *)   fail "3. GET /stream/1/evil.exe → $code (ожидается 400)" ;;
esac
code=$(curl -s -m4 -o /dev/null -w '%{http_code}' -H 'Host: evil.example/path' "http://127.0.0.1:$PORT/go2rtc.yaml")
case "$code" in
  400) ok "3. GET /go2rtc.yaml с невалидным Host → 400" ;;
  *)   fail "3. GET /go2rtc.yaml с невалидным Host → $code (ожидается 400)" ;;
esac

# 3b. Автогенерированный /data/api_token: файл 0600, значение не в логе, доступ по нему
TOKEN_FILE="$SMOKE_DATA/api_token"
if [ -s "$TOKEN_FILE" ]; then
  TOKEN_MODE=$(stat -c '%a' "$TOKEN_FILE" 2>/dev/null || echo "?")
  if [ "$TOKEN_MODE" = "600" ]; then
    ok "3b. api_token создан с правами 0600"
  else
    fail "3b. api_token права $TOKEN_MODE (ожидается 600)"
  fi
  TOKEN_VAL=$(tr -d '\r\n' < "$TOKEN_FILE")
  if grep -qF "$TOKEN_VAL" "$LOG"; then
    fail "3b. значение api_token попало в лог"
  else
    ok "3b. значение api_token отсутствует в логе"
  fi
  for u in /people /archive; do
    code=$(curl -s -m4 -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $TOKEN_VAL" "http://127.0.0.1:$PORT$u")
    case "$code" in
      200) ok "3b. GET $u с Bearer-токеном → 200" ;;
      *)   fail "3b. GET $u с Bearer-токеном → $code" ;;
    esac
  done
else
  fail "3b. файл $TOKEN_FILE не создан"
fi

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

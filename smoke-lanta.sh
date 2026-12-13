#!/usr/bin/env bash
# Локальный смоук lanta-cam-proxy: без HA, без docker, без реального LanTa-облака.
# Использование: smoke-lanta.sh [/path/to/lanta-cam-proxy]
# Код возврата 0 = все проверки прошли, 1 = есть FAIL.
set -u

SRC=${1:-/workspace/lanta-addon/lanta-cam-proxy}
PORT=${PORT:-18199}
VENV=${VENV:-/tmp/opencode/venv-lanta}
LOG=/tmp/opencode/smoke-lanta.log
FAILED=0

ok()   { printf 'OK   %s\n' "$1"; }
fail() { printf 'FAIL %s\n' "$1"; FAILED=1; }
skip() { printf 'SKIP %s\n' "$1"; }

[ -f "$SRC/proxy.py" ] || { echo "нет $SRC/proxy.py"; exit 1; }

# 1. Синтаксис Python
if python3 -m py_compile "$SRC/proxy.py" 2>"$LOG.py"; then ok "1. py_compile"; else fail "1. py_compile: $(cat "$LOG.py")"; fi

# 2. Версия: config.yaml == VERSION в proxy.py == верхний пункт CHANGELOG
CFG_V=$(grep -m1 '^version:' "$SRC/config.yaml" | tr -dc '0-9.')
PY_V=$(grep -m1 '^VERSION = ' "$SRC/proxy.py" | tr -dc '0-9.')
CL_V=$(grep -m1 -oE '^## \[[0-9.]+' "$SRC/CHANGELOG.md" | tr -dc '0-9.')
if [ -n "$CFG_V" ] && [ "$CFG_V" = "$PY_V" ] && [ "$CFG_V" = "$CL_V" ]; then
  ok "2. версия согласована ($CFG_V)"
else
  fail "2. версии расходятся: config.yaml=$CFG_V proxy.py=$PY_V CHANGELOG=$CL_V"
fi

# 3. Запуск с пустыми опциями + HTTP-эндпоинты
[ -x "$VENV/bin/python" ] || python3 -m venv "$VENV" >/dev/null 2>&1
"$VENV/bin/pip" install -q aiohttp aiomqtt >/dev/null 2>&1 || fail "3a. pip install aiohttp aiomqtt"
mkdir -p /tmp/opencode/lanta-data
cp "$SRC/proxy.py" /tmp/opencode/lanta-smoke.py

( cd /tmp/opencode && PORT=$PORT "$VENV/bin/python" lanta-smoke.py >"$LOG" 2>&1 & echo $! >/tmp/opencode/lanta-smoke.pid )
sleep 6
for u in / /go2rtc.yaml /people /archive /auth; do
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

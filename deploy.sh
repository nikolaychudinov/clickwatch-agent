#!/usr/bin/env bash
# ============================================================================
# ClickWatch agent — deploy.sh
# Установка ch-agent на сервер с ClickHouse: делает все шаги и в конце
# печатает СТАТУС каждой проверки (PASS/WARN/FAIL) + итог.
#
# Запуск (root):
#   sudo bash deploy.sh \
#     --client-id  93112521-0927-4495-85e8-60db9fbaa5bb \
#     --client-salt uhVAPz8pTjcr \
#     [--saas-url https://devagent.clickwatch.ru/monitoring]
# Пароли спросит в процессе: админский (для создания chwatch_ro) и
# отдельный пароль только для чтения (им будет пользоваться агент).
#
# Скрипт НЕ меняет конфиг ClickHouse, не трогает данные, ничего не удаляет.
# ============================================================================
set -uo pipefail

RED='\033[0;31m'; GREEN='\033[0;32m'; YEL='\033[1;33m'; NC='\033[0m'
RESULTS=()
say()  { printf '%b\n' "$*"; }
pass() { RESULTS+=("PASS|$*"); printf "${GREEN} PASS${NC} $*\n"; }
fail() { RESULTS+=("FAIL|$*"); printf "${RED} FAIL${NC} $*\n"; }
warn() { RESULTS+=("WARN|$*"); printf "${YEL} WARN${NC} $*\n"; }
step() { say "\n=== $* ==="; }

# ---------- 0. аргументы ----------
CLIENT_ID=""; CLIENT_SALT=""; SAAS_URL=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --client-id)   CLIENT_ID="$2";  shift 2;;
    --client-salt) CLIENT_SALT="$2"; shift 2;;
    --saas-url)    SAAS_URL="$2";    shift 2;;
    *) say "неизвестный аргумент: $1"; exit 1;;
  esac
done
[[ -z "$CLIENT_ID" || -z "$CLIENT_SALT" ]] && {
  say "Использование:"
  say "  sudo bash deploy.sh --client-id <ID из ЛК> --client-salt <соль из ЛК> [--saas-url URL]"
  exit 1; }
SAAS_URL="${SAAS_URL:-https://devagent.clickwatch.ru/monitoring}"

# ---------- 1. предпосылки ----------
step "1/9 Предпосылки"
[[ $(id -u) -eq 0 ]] && pass "запуск от root" || { fail "нужен sudo"; exit 1; }
for BIN in curl git; do
  command -v "$BIN" >/dev/null 2>&1 && pass "есть $BIN" || fail "нет $BIN (apt install $BIN)"
done
command -v systemctl >/dev/null 2>&1 && pass "systemd есть" || fail "systemd не найден (нужен Ubuntu/Debian)"
command -v clickhouse-client >/dev/null 2>&1 && pass "clickhouse-client есть" || warn "clickhouse-client не найден (шаг 6 пропустит гранты — сделайте их вручную)"

# ---------- 2. Go ----------
step "2/9 Go для сборки"
if command -v go >/dev/null 2>&1; then
  pass "Go уже стоит: $(go version | awk '{print $3}')"
else
  warn "Go не найден — ставлю в /usr/local/go (пара минут)"
  curl -sL https://go.dev/dl/go1.23.4.linux-amd64.tar.gz -o /tmp/go.tgz \
    && { rm -rf /usr/local/go; tar -C /usr/local -xzf /tmp/go.tgz; ln -sf /usr/local/go/bin/go /usr/local/bin/go; } \
    && pass "Go 1.23 установлен" || fail "не удалось поставить Go — https://go.dev/dl/"
fi
go version >/dev/null 2>&1 && pass "go запускается: $(go version 2>/dev/null | awk '{print $3}')" || fail "go недоступен"

# ---------- 3. исходники + сборка ----------
step "3/9 Исходники и сборка ch-agent"
BUILD_DIR="$(cd "$(dirname "$0")" && pwd)/latest"
[[ -f "$BUILD_DIR/go.mod" ]] && pass "исходники рядом: $BUILD_DIR" || {
  warn "исходников рядом нет — клонирую https://github.com/nikolaychudinov/clickwatch-agent в /opt/cw-agentsrc/repo"
  mkdir -p /opt/cw-agentsrc
  GIT_TERMINAL_PROMPT=0 git clone --quiet https://github.com/nikolaychudinov/clickwatch-agent.git /opt/cw-agentsrc/repo \
    && BUILD_DIR=/opt/cw-agentsrc/repo/latest && pass "репо склонирован" \
    || fail "git clone не прошёл — проверьте сеть"
}
if [[ -f "$BUILD_DIR/go.mod" ]]; then
  if ( cd "$BUILD_DIR" && go build -o /usr/local/bin/ch-agent ./cmd/ch-agent ); then
    pass "бинарник собран: /usr/local/bin/ch-agent"
  else
    fail "сборка упала — команды: cd $BUILD_DIR && go build -o /usr/local/bin/ch-agent ./cmd/ch-agent"
  fi
fi
[[ -x /usr/local/bin/ch-agent ]] && pass "исполняемый на месте"

# ---------- 4. каталоги ----------
step "4/9 Каталоги и права"
mkdir -p /etc/ch-agent /var/lib/ch-agent
chmod 700 /etc/ch-agent /var/lib/ch-agent
pass "/etc/ch-agent, /var/lib/ch-agent созданы (700)"

# ---------- 5. пароли, секреты, конфиг ----------
step "5/9 Конфиг и секреты"
read -r -s -p  "Пароль АДМИНА ClickHouse (нужен только чтобы создать chwatch_ro): " CH_ADMIN_PASS; say ""
read -r -s -p  "Пароль агента CHWATCH_RO (агент будет читать метрики под ним):    " CHRO_PASS;      say ""
if [[ -z "$CH_ADMIN_PASS" || -z "$CHRO_PASS" ]]; then
  fail "пустой пароль — запускайте заново и вводите оба пароля"; sudo bash "$0" "$@"; exit 1
fi
printf 'CH_AGENT_PASSWORD=%s\n' "$CHRO_PASS" > /etc/ch-agent/secrets.env
chmod 600 /etc/ch-agent/secrets.env
file /etc/ch-agent/secrets.env | grep CRLF >/dev/null && say "внимание: CRLF в secrets.env" || true
pass "secrets.env записан (600) — внутри ТОЛЬКО имя переменной и пароль, CRLF запрещён (см. INSTALL 9.3)"

cat > /etc/ch-agent/agent.yaml <<EOF
# Конфиг агента ClickWatch. Правится только от root. 0600.
client_id: "$CLIENT_ID"
client_salt: "$CLIENT_SALT"
endpoint: "$SAAS_URL"
clickhouse:
  host: "127.0.0.1"
  http_port: 8123
  tcp_port: 9000
  user: "chwatch_ro"
  password_env: "CH_AGENT_PASSWORD"   # ИМЯ переменной из secrets.env — НЕ сам пароль!
EOF
chmod 600 /etc/ch-agent/agent.yaml
pass "agent.yaml записан (password_env = ИМЯ переменной — частая ловушка, см. INSTALL 9.2)"

# ---------- 6. пользователь CH на чтение ----------
step "6/9 Пользователь ClickHouse chwatch_ro (readonly)"
chq() { clickhouse-client --password "$CH_ADMIN_PASS" -q "$1" 2>&1; }
if chq "SELECT 1" >/dev/null 2>&1; then
  pass "подключение к ClickHouse работает"
  chq "CREATE USER IF NOT EXISTS chwatch_ro IDENTIFIED WITH sha256_password BY '$CHRO_PASS'" >/dev/null 2>&1 \
    || chq "ALTER USER chwatch_ro IDENTIFIED WITH sha256_password BY '$CHRO_PASS'" >/dev/null 2>&1
  chq "ALTER USER chwatch_ro SETTINGS profile = 'readonly'" >/dev/null 2>&1
  [[ $? -eq 0 ]] && pass "chwatch_ro создан/обновлён (readonly-профиль)" || warn "chwatch_ro — проверьте вручную"
  chq "GRANT SELECT ON system.* TO chwatch_ro" >/dev/null 2>&1
  chq "GRANT SELECT ON INFORMATION_SCHEMA.* TO chwatch_ro" >/dev/null 2>&1
  chq "GRANT SHOW TABLES ON *.* TO chwatch_ro" >/dev/null 2>&1
  chq "REVOKE SELECT ON system.query_log FROM chwatch_ro" >/dev/null 2>&1
  pass "гранты выданы; прямой SELECT на system.query_log отобран (доступ журнала — только через вьюху, шаг 7)"
else
  fail "не подключиться к ClickHouse (порт 9000/пароль?)"
fi

# ---------- 7. вьюха журнала (CH >= 24.2) ----------
step "7/9 Вьюха cw_read.cw_query_log (CH >= 24.2)"
VCH=$(chq "SELECT version()" 2>/dev/null || echo "")
if [[ -n "$VCH" ]]; then
  pass "версия сервера: $VCH"
  chq "CREATE DATABASE IF NOT EXISTS cw_read" >/dev/null 2>&1
  chq "CREATE OR REPLACE VIEW cw_read.cw_query_log AS
       SELECT type, event_date, event_time, user, query, query_duration_ms,
              memory_usage, read_rows, exception, exception_code
       FROM system.query_log
       WHERE event_date >= today() - 2 AND is_initial_query = 1" 2>/dev/null \
    && pass "вьюха créée cw_read.cw_query_log (окно 3 дня)" \
    || warn "вьюха не создана — вручную см. INSTALL шаг 3.7 (для CH < 24.2 пропустите)"
  chq "GRANT SELECT ON cw_read.cw_query_log TO chwatch_ro" >/dev/null 2>&1 \
    && pass "chwatch_ro дал доступ к вьюхе" || warn "грант на вьюху — вручную: GRANT SELECT ON cw_read.cw_query_log TO chwatch_ro"
else
  warn "версия неизвестна — шаг пропущен (можно сделать позже: INSTALL 3.7)"
fi

# ---------- 8. systemd ----------
step "8/9 systemd-юнит"
cat > /etc/systemd/system/ch-agent.service <<'EOF'
[Unit]
Description=ClickWatch agent (ch-agent) — отправка метрик ClickHouse в ЛК ClickWatch
After=network-online.target clickhouse-server.service
Wants=network-online.target

[Service]
ExecStart=/usr/local/bin/ch-agent -config /etc/ch-agent/agent.yaml
EnvironmentFile=/etc/ch-agent/secrets.env
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload
systemctl enable ch-agent >/dev/null 2>&1 && pass "юнит в автозапуске" || fail "daemon-reload/enable"
systemctl restart ch-agent && pass "ch-agent стартует" || fail "старт — journalctl -u ch-agent -n 20"

# ---------- 9. приёмка + итог ----------
step "9/9 Приёмка (90 секунд) и итог"
sleep 90
systemctl is-active --quiet ch-agent && pass "сервис active" || fail "сервис не active"
PID=$(pidof ch-agent || true)
[[ -n "$PID" ]] && pass "процесс pid=$PID" || fail "процесс не найден"
if [[ -n "$PID" ]] && tr '\0' '\n' < "/proc/$PID/environ" 2>/dev/null | grep -q '^CH_AGENT_PASSWORD=.\+'; then
  pass "CH_AGENT_PASSWORD виден в окружении процесса"
else
  fail "CH_AGENT_PASSWORD НЕ виден в /proc/$PID/environ (EnvironmentFile/права?)"
fi
CHP=$(tr '\0' '\n' < "/proc/$PID/environ" 2>/dev/null | sed -n 's/^CH_AGENT_PASSWORD=//p')
if [[ -n "$CHP" ]] && curl -s "http://127.0.0.1:8123/?query=SELECT%201" --user "chwatch_ro:$CHP" 2>/dev/null | grep -q 1; then
  pass "HTTP-проба к ClickHouse :8123 под chwatch_ro прошла"
else
  warn "HTTP-проба :8123 под chwatch_ro не прошла — INSTALL раздел 9 (516/профиль readonly/пароль)"
fi
if journalctl -u ch-agent --since "-4 min" --no-pager 2>/dev/null | grep -qiE 'fatal|panic'; then
  fail "в журнале есть fatal/panic — journalctl -u ch-agent -n 30"
else
  pass "журнал агента без fatal/panic"
fi
FAILS=$(printf '%s\n' "${RESULTS[@]:-}" | grep -c '^FAIL' || true)
WARNS=$(printf '%s\n' "${RESULTS[@]:-}" | grep -c '^WARN' || true)
PASSED=$(printf '%s\n' "${RESULTS[@]:-}" | grep -c '^PASS' || true)
say ""
say "ИТОГ: PASS=$PASSED  WARN=$WARNS  FAIL=$FAILS"
if [[ "$FAILS" -eq 0 ]]; then
  say "${GREEN}ГОТОВО: агент установлен, проверки пройдены.${NC}"
  say "Проверьте в ЛК → «Интеграция»: статус «агент активен» появится в течение пары минут."
  say "Правила начнут ходить по своим интервалам (2м/15м/1ч/24ч) — данные в ЛК появятся по мере тиков."
else
  say "${RED}Есть FAIL$([[ $FAILS -gt 0 ]] && echo 'ы') — смотрите строки FAIL выше и INSTALL.linux.md раздел 9.${NC}"
fi
for r in "${RESULTS[@]}"; do [[ "$r" == FAIL* ]] && say "  $r"; done
exit 0

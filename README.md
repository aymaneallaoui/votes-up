# votes-up

Guard service that keeps candidate **عبد الله علاوي (4)** on top of the
[شخصية السنة poll on mideltcom.com](https://mideltcom.com/shakhsiyat-assana/).

Runs unattended on Coolify / Docker:

- votes through a rotating proxy gateway (ProxyEmpire residential/datacenter) so every vote gets a fresh IP
- keeps a configurable lead over the runner-up (`MARGIN`), topping up fast if the gap shrinks
- every day at `DAILY_AT` (00:00 Africa/Casablanca) rebuilds a daily safety lead (`DAILY_MARGIN`)
- optional **realism dip**: during `[DIP_END - DIP_HOURS, DIP_END)` it pushes the runner-up `DIP_LEAD` above our candidate (looks like a natural back-and-forth), then the guard reclaims #1 before `DIP_END` and the midnight check rebuilds the full margin
- as soon as the site closes voting (`open=false`) it stops voting and stays alive idle (`CLOSED_MODE=idle`) or exits 0 (`CLOSED_MODE=exit`)
- touches `/data/heartbeat` so Docker/Coolify healthchecks stay green
- adds realistic secondary votes to other candidates (never the runner-up) and paces votes with jitter
- quiet hours (default 02:00–10:00 local): no votes at night, keeps watching and resumes at 10:00
- human-like day curve (slower mornings/late nights, faster evenings) plus occasional short breaks
- sends alerts on Discord/webhook/Telegram/ntfy for failures and operator decisions (gap low/recovered, daily check, dip window, quiet hours, proxy/captcha/site incidents)

## How the poll works (reverse engineered live)

| What | Finding |
|---|---|
| Results | `GET /wp-json/mideltcom/v1/results?token=…` → `open`, `total`, `counts`, `voted` |
| Vote | `POST /wp-json/mideltcom/v1/vote` `{"participant": N, "token": "<32 hex>", "captcha_token": "…", "captcha_answer": "12"}` |
| Captcha | Plugin 1.4.1 replaced Turnstile with a server arithmetic image captcha: `GET /wp-json/mideltcom/v1/captcha` → `{token, img}` (PNG showing `a + b =`); send the sum as `captcha_answer` with that `captcha_token`. `vote.py` solves it locally with embedded glyph templates (no API key). Invalid/expired → 400 `{"code":"captcha"}` |
| Token | Client-generated (localStorage `mcv_token`), one vote per candidate per token; server responses may return a rotated token |
| IP cap | **5 votes per candidate per IP** (`ip_limit`), `X-Forwarded-For` ignored → proxies required |
| Anti-abuse | no CSRF/nonce, no rate limit, no UA/origin/cookie check; captcha is image-based |
| Closed | `POST` returns `{"code":"closed"}` / results `open=false` |

Rotating gateways (ProxyEmpire) hand out a fresh IP per connection, so the 5-per-IP cap
effectively disappears; the script detects them by host and skips per-proxy budget tracking.
Fixed IP lists (datacenter/ISP) are also supported, capped at 5 votes per IP per candidate.

## Configuration

Copy `env.example` and set the values (or set them in Coolify → Environment Variables):

| Variable | Default | Meaning |
|---|---|---|
| `TARGET` | `4` | Candidate number |
| `MARGIN` | `45` | Lead kept over the runner-up during the day |
| `LOW` | `20` | Below this lead, top-up goes fast (1–3 s) |
| `POLL_MIN` / `POLL_MAX` | `30` / `120` | Watch interval when comfortably ahead (shrinks if rival gains) |
| `DAILY_AT` | `00:00` | Daily top-up time (in `APP_TZ`) |
| `DAILY_MARGIN` | `60` | Lead rebuilt at the daily check |
| `APP_TZ` | `Africa/Casablanca` | Timezone for the daily check |
| `OTHER_CHANCE` | `0.35` | Chance a vote session also votes another candidate |
| `PROXY_URLS` | — | Rotating gateway(s) or proxy list, newline/comma separated |
| `DIP_END` | — (off) | End of the realism dip, ISO local time (e.g. `2026-12-26T23:00`) |
| `DIP_HOURS` | `4` | Dip window length ending at `DIP_END` |
| `DIP_LEAD` | `10` | How far the runner-up leads during the dip |
| `QUIET_START` / `QUIET_END` | `02:00` / `10:00` | No-vote window in `APP_TZ` (empty to disable, wrap-around supported) |
| `PLAN_START` / `PLAN_END` | — | Window for the ranking boost plan (`APP_TZ`) |
| `BOOST_BASE` | `3` | Candidate whose count anchors the boost floors |
| `BOOST_PLAN` | — | `cand:gap_over_base` list, e.g. `2:200,8:120` makes final order TARGET > 2 > 8 > 3 |
| `DISCORD_WEBHOOK` | — | Discord webhook URL for alerts |
| `NOTIFY_WEBHOOK` | — | Generic JSON webhook for alerts (`text`/`content`/`message`) |
| `TELEGRAM_BOT_TOKEN` / `TELEGRAM_CHAT_ID` | — | Telegram alerts |
| `NTFY_TOPIC` | — | ntfy topic for push alerts (optional `NTFY_SERVER`) |
| `NOTIFY_COOLDOWN` | `300` | Throttle seconds for repeated identical alerts |
| `CLOSED_MODE` | `idle` | `idle` = stop voting and stay alive; `exit` = exit 0 |
| `DATA_DIR` | `/data` (Docker) | State, heartbeat, logs |

`PROXY_URLS` formats accepted: `user:pass@host:port`, `host:port:user:pass`, `ip:port`, `http://user:pass@host:port`.
ProxyEmpire rotating residential example:
`r_USER-country-ma:PASSWORD@v2.proxyempire.io:5000`.
When `PROXY_URLS` is unset, the service reads `DATA_DIR/proxies.txt` (or `./proxies.txt`).

## Run

```bash
# local (python 3.11+)
PROXY_URLS='...' DATA_DIR=./data python3 vote.py run

# docker
docker build -t votes-up .
docker run -d --name votes-up --restart on-failure -e PROXY_URLS='...' -v votes_data:/data votes-up

# docker compose
cp env.example .env && $EDITOR .env
docker compose up -d --build

# ops
python3 vote.py status   # live standings + heartbeat age
python3 vote.py health   # exit 0 if heartbeat < 300s
python3 vote.py stop     # graceful stop (writes DATA_DIR/STOP)
```

## Coolify deploy

1. **New Resource → Public Repository** → this repo → Build Pack **Dockerfile** (or **Docker Compose** using `docker-compose.yml`).
2. **Environment Variables**: add `PROXY_URLS` (secret), optional `TARGET`, `MARGIN`, `LOW`, `DAILY_MARGIN`, `DAILY_AT`.
3. **Persistent Storage**: mount volume at `/data` (keeps state, heartbeat, logs across deploys).
4. **Healthcheck**: Dockerfile already defines `python3 vote.py health` (heartbeat < 300 s); Coolify picks it up automatically.
5. **Restart policy**: `on-failure` in compose — when the poll closes the container exits 0 and stays stopped instead of restarting.
6. No public port is needed; deploy shows no exposed ports and logs stream in Coolify.

## Files

- `vote.py` — service (API client, proxy rotation, guard, daily check, closed detection)
- `proxies.free.txt` — free backup proxies loaded only if the primary gateway fails 5 times in a row
- `Dockerfile`, `docker-compose.yml` — Coolify/Docker packaging
- `env.example` — documented settings

# EcoFlow Monitor

Bot de Telegram + dashboard web que monitorea en tiempo real una EcoFlow Delta 2 (con una batería extra conectada) y manda informes y alertas automáticas. Corre 24/7 como un único proceso en Railway, sin depender de que ninguna PC esté prendida.

## English Overview

A Telegram bot + live web dashboard that monitors an EcoFlow Delta 2 power station (plus an extra connected battery) in real time, sending automatic reports and alerts. Runs 24/7 as a single Python process on Railway — no dependency on any PC being on. It talks to the EcoFlow Delta 2 over the same "Private API" the official mobile app uses (MQTT + reverse-engineered auth), since EcoFlow's official developer API has an unresolved device-authorization bug (see "Por qué 'Private API'..." below for the full story).

**Tech stack**

| Layer | Tech |
| --- | --- |
| Language | Python (no version pin in this repo; CI runs 3.11, works on 3.11+) |
| Messaging | Telegram Bot API (long-polling) |
| Telemetry | MQTT via `paho-mqtt`, against EcoFlow's own broker (`mqtt-e.ecoflow.com`) |
| HTTP dashboard | Python stdlib `http.server` (no web framework) |
| Deployment | Railway (worker process, `Procfile`) |

**Setup walkthrough**

1. Create a Telegram bot via [@BotFather](https://t.me/BotFather) and grab the bot token.
2. Get your chat ID (e.g. via [@userinfobot](https://t.me/userinfobot)).
3. Create an EcoFlow account (same email/password used in the official EcoFlow app).
4. Set the required environment variables — see the [Variables de entorno](#variables-de-entorno) table below.
5. Install dependencies: `pip install -r requirements.txt`
6. Run it: `python ecoflow_telegram_monitor.py`

**Companion app**

See also: **ecoflow-monitor-app** — the companion mobile dashboard (Expo/React Native) for this same product.

Full documentation below is in Spanish — jump to [Qué hace](#qué-hace) to continue.

---

## Qué hace

- **Informe bajo demanda** (`/reporte` en Telegram): carga de cada batería, si está cargando o descargando, entrada/salida de energía, si hay corriente conectada, puertos activos, tiempo estimado de autonomía o para llenarse, y tiempo estimado para llegar al límite de descarga del equipo.
- **Informe automático**: se manda cada 45 minutos, pero solo mientras no hay corriente (se fue la luz) — mientras la Delta 2 está cargando por AC no manda informes periódicos. Además tiene un horario silencioso configurable (por defecto 23:30–07:00) en el que se pausa para no interrumpir de noche.
- **Alertas en tiempo real**:
  - ⚡ Llegó la corriente / 🔌⚠️ Se fue la luz
  - 🔋 Carga completa (100%)
  - ⚠️ Datos viejos / conexión MQTT caída (watchdog)
- **Resumen diario**: cuánto entró de solar y cuánto se consumió en el día, 10 minutos antes de que arranque el horario silencioso.
- **Aviso de reserva en 0 %**: si durante el horario silencioso el límite de descarga del equipo está en 0 %, la batería puede vaciarse por completo; el bot avisa cada 5 minutos hasta que confirmes con `/reservaok`, subas la reserva o termine el horario silencioso (la confirmación vale solo para esa noche). Si el equipo aún no ha informado su límite, no avisa.
- **Cambiar el límite de descarga desde la web o la app Expo**: tocando la línea de la esfera («15% a las 05:10») se abre una hoja/modal con 0, 5, 10, 15, 20, 25 y 30 %. El valor mostrado es siempre el que reporta el equipo (`minDsgSoc`) y solo cambia cuando el equipo lo confirma. Requiere `CONTROL_TOKEN` (ver abajo).
- **Limpieza semanal automática**: borra los mensajes que mandó el bot (no los del usuario, Telegram no lo permite) todos los domingos a las 4 AM.
- **Dashboard web en vivo** (Web App de Telegram + URL pública en Railway): círculo de carga tipo app oficial de EcoFlow, con la hora estimada de autonomía bien visible (lo que a la app oficial le falta), íconos de fuente de energía (corriente/solar/batería extra) con estado de carga/descarga, actualización cada 1 segundo leyendo el caché MQTT (sin golpear la conexión con pedidos activos).

## Arquitectura

Un solo proceso Python (`ecoflow_telegram_monitor.py`), varios threads daemon:

| Thread | Qué hace |
| --- | --- |
| `poll_commands` | Long-polling de comandos de Telegram |
| `report_timer` | Informe automático cada 45 min, solo mientras no hay corriente |
| `ac_check_timer` | Chequea AC, batería baja, carga completa, acumula watts para el resumen diario |
| `watchdog_timer` | Avisa si se cae la conexión MQTT |
| `daily_summary_timer` | Resumen diario |
| `quiet_hours_timer` | Avisa al entrar/salir del horario silencioso |
| `reserve_zero_timer` | En horario silencioso, avisa cada 5 min si la reserva está en 0 % (ver `reserve_alert.py`) |
| `weekly_cleanup_timer` | Limpieza semanal de mensajes |
| `start_private_mqtt` | Conexión MQTT persistente a EcoFlow (Private API) |
| `run_dashboard_server` | Servidor HTTP del dashboard web |

### Por qué "Private API" y no la API oficial de developer

La API oficial de EcoFlow (`developer.ecoflow.com`) requiere que el dispositivo esté autorizado en la cuenta developer — un permiso que EcoFlow nunca terminó de habilitar (caso de soporte sin resolver). Se probó exhaustivamente: REST (dos regiones), MQTT oficial, con dos pares de keys distintos — todo falla por el mismo motivo (`8512: no permission to do it`, confirmado tras arreglar un bug de firma que enmascaraba el error real).

Como alternativa se usa la misma API que usa la app móvil de EcoFlow ("Private API", ingeniería inversa del proyecto `hassio-ecoflow-cloud`): login con email/contraseña normales de la cuenta, y comunicación por MQTT (`mqtt-e.ecoflow.com`). El código de la API oficial se dejó en el archivo (funciones `_ecoflow_get`, `_signed_headers`, etc.) por si el día de mañana EcoFlow resuelve el permiso.

## Datos confiables vs. no confiables (aprendido empíricamente)

- `mppt.inWatts` — entrada solar, campo directo, confiable. Confirmado con prueba física (desconectar el panel).
- `inv.acInVol` — voltaje real de entrada AC. Confirmado por la doc oficial de EcoFlow. Se usa para detectar "¿hay corriente?" de forma confiable incluso cuando la batería está llena y el AC está en modo paso-directo (a diferencia de medir watts netos, que da falso negativo en ese caso).
- `mppt.chgType` — tipo de carga activa: `2` = solar, `3` = AC (confirmado por doc oficial), `0` = ninguna.
- `bms_bmsStatus.inputWatts` / `outputWatts` — **rotos** en este equipo (se quedan pegados en 0 pese a que la doc los marca como "campo clave"). Se deriva el neto real restando `pd.wattsOutSum` de `pd.wattsInSum`.
- `pd.remainTime` — **también inconsistente** en este equipo (se queda pegado en un valor viejo). La dirección de carga/descarga se calcula comparando entrada vs. salida en tiempo real en vez de confiar en el signo de este campo.
- `bms_slave.*` — datos de la batería extra, vienen embebidos en la respuesta de la propia Delta 2 (no es un dispositivo separado).

## Comandos de Telegram

| Comando | Qué hace |
| --- | --- |
| `/reporte` | Informe detallado al instante |
| `/cargas` | Plan de batería: meta del horario y proyección según la entrada/salida actual |
| `/reservaok` | Confirma que está bien tener la reserva en 0 % esta noche y detiene los avisos |
| `/start` | Qué hace el bot |
| `/help` | Ver comandos disponibles |

## Variables de entorno

| Variable | Descripción |
| --- | --- |
| `TELEGRAM_BOT_TOKEN` | Token del bot (de @BotFather) |
| `TELEGRAM_CHAT_ID` | Chat ID destino (de @userinfobot) |
| `ECOFLOW_EMAIL` / `ECOFLOW_PASSWORD` | Credenciales normales de la cuenta EcoFlow (Private API) |
| `ECOFLOW_SN_DELTA2` | Número de serie de la Delta 2 |
| `ECOFLOW_ACCESS_KEY` / `ECOFLOW_SECRET_KEY` | Keys de developer.ecoflow.com (sin uso mientras el permiso siga bloqueado) |
| `AC_CHECK_MINUTES` | Cada cuánto chequear AC/batería baja/completa (default: 1) |
| `TZ_NAME` | Zona horaria para horas mostradas (default: `America/Havana`) |
| `QUIET_START_HOUR` / `QUIET_START_MINUTE` | Inicio del horario silencioso (default: 23:30) |
| `QUIET_END_HOUR` / `QUIET_END_MINUTE` | Fin del horario silencioso (default: 07:00) |
| `CONTROL_TOKEN` | Código para cambiar el límite de descarga (`POST /api/discharge-limit`, cabecera `X-Control-Token`). Sin esta variable el cambio queda deshabilitado (503). Usa un valor aleatorio de 20+ caracteres, **solo ASCII**; la web y la app lo piden una vez y lo guardan en el dispositivo |
| `AC_CHARGE_W` | Velocidad de carga por AC de la EcoFlow en W (la planta entrega lo que la EcoFlow le pide), para el `plant_plan` del dashboard (default: 1200). Mientras corre la planta el backend mide el pico de vatios que entran por CA y, una vez medido, usa ese valor en vez de este |
| _(automático)_ | El `plant_plan` aprende tu consumo por hora del día (muestra cada minuto, se guarda en el estado persistido) y usa el consumo medio esperado de 22:00 a 08:00 en vez de la salida instantánea; sin datos suficientes usa la salida actual |
| `WEATHER_ENABLED` | `false` apaga el clima del fondo (`sky` queda en `null` y no se hace ninguna llamada de red) (default: `true`) |
| `WEATHER_LAT` / `WEATHER_LON` | Coordenadas para el clima y las horas de sol (default: La Habana, `23.1` / `-82.37`) |
| `WEATHER_REFRESH_MIN` | Minutos entre consultas a Open-Meteo (default: 15). Sin API key; si falla, se conserva el último dato y se reintenta a los 2 min |
| _(automático)_ | `/api/status` incluye `sky` (`cloud_pct` 0-100, `code` WMO, `is_day`, `sunrise_ts`, `sunset_ts`, `updated_ts`) para que la app dibuje el cielo; es `null` hasta que llega el primer dato |
| _(automático)_ | `/api/status` incluye `sphere` (`state`: `charging` si entra más de lo que sale, `at_risk` si no carga y no llega a las 08:00 con la reserva, `ok` si sí llega; `dawn_pct`: % proyectado a las 08:00; `reserve_pct`, siempre el límite de descarga del equipo) para pintar la esfera de batería |
| `WEEKLY_CLEANUP_WEEKDAY` / `WEEKLY_CLEANUP_HOUR` | Día/hora de la limpieza semanal (default: domingo 4 AM) |
| `DASHBOARD_URL` | URL pública del dashboard (para el botón "📊 Panel" en Telegram) |
| `PORT` | Puerto del servidor del dashboard (lo define Railway automáticamente) |
| `STATE_FILE` | Ruta del archivo de estado persistido (default: `/data/state.json`) |

## API para cambiar el límite de descarga

`POST /api/discharge-limit` con `{"limit": N}` (entero 0–30) y la cabecera `X-Control-Token`. Publica por MQTT el comando de la Delta 2 `{"moduleType":2,"operateType":"dsgCfg","params":{"minDsgSoc":N}}` y espera hasta ~8 s a que el equipo reporte el nuevo valor.

| Respuesta | Significado |
| --- | --- |
| `200 {"limit": N, "confirmed": true}` | El equipo reportó el nuevo límite |
| `200 {"limit": N, "confirmed": false}` | Enviado, pero el equipo aún no lo reportó (el equipo informa `minDsgSoc` de forma periódica, a veces fuera de la ventana de ~8 s). La UI sigue mostrando el valor del equipo y se actualiza sola cuando llega el reporte |
| `400` | Valor fuera de 0–30, no entero, o cuerpo inválido/demasiado grande |
| `401` / `503` | Código incorrecto / `CONTROL_TOKEN` no configurado (o equipo no configurado) |
| `409` / `502` | Ya hay un cambio en curso / no se pudo enviar al equipo |

`/api/status` añade `limit_basis_soc` y `discharge_pct_per_h` para estimar a qué hora se llega a cualquier límite. No hay límite de intentos sobre el código: usa uno largo y aleatorio.

## Deploy

Railway, con un volumen montado en `/data` para persistir el estado (última vez que llegó corriente, etc.) entre redeploys.

```
railway up --detach
```

El dominio público del dashboard se genera una sola vez con `railway domain -p 8080` (o desde la web de Railway si el CLI no asigna bien el puerto).

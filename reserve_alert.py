"""Aviso de reserva en 0 % durante el horario silencioso.

Si al entrar en el horario silencioso (o durante él) el límite de descarga del
equipo está en 0 %, la batería puede vaciarse por completo. Se avisa por
Telegram cada REMINDER_SECONDS hasta que el usuario confirma con /reservaok,
la reserva sube de 0 o termina el horario silencioso.

Aquí solo vive la lógica pura (sin red ni estado global) para poder probarla;
el hilo que la ejecuta y el comando viven en ecoflow_telegram_monitor.py y
telegram_bot.py.
"""

REMINDER_SECONDS = 300


def _fresh() -> dict:
    return {"acked": False, "last_sent": None}


def step(state: dict, in_quiet: bool, limit, now: float) -> tuple[dict, bool]:
    """Un tick del aviso. Devuelve (estado nuevo, ¿hay que enviar el aviso?).

    `limit` es el límite de descarga del equipo en %, o None si no se conoce
    (en ese caso no se toca nada, para no perder la confirmación por un hueco
    en los datos).
    """
    state = dict(state)
    if not in_quiet:
        return _fresh(), False
    if limit is None:
        return state, False
    if limit != 0:
        return _fresh(), False
    if state["acked"]:
        return state, False
    last = state["last_sent"]
    if last is None or now - last >= REMINDER_SECONDS:
        state["last_sent"] = now
        return state, True
    return state, False


def acknowledge(state: dict, in_quiet: bool, limit) -> tuple[dict, str]:
    """El usuario dice que está bien tener la reserva en 0 %.

    Resultado: "ok" (se anotó), "already" (ya estaba anotado) o "nothing"
    (no hay ningún aviso activo que confirmar).
    """
    state = dict(state)
    if not in_quiet or limit != 0:
        return state, "nothing"
    if state["acked"]:
        return state, "already"
    state["acked"] = True
    return state, "ok"


def alert_text() -> str:
    return (
        "⚠️ La reserva de descarga está en 0 %: esta noche la batería puede vaciarse por completo. "
        "Te lo recuerdo cada 5 min.\n\n"
        "Si está bien que esté en 0, responde /reservaok y dejo de avisar. "
        "También se detiene si subes la reserva."
    )

"""Dashboard web (HTTP puro, sin framework) + toda la lógica de cálculo de
métricas/mensajes que alimenta tanto ese dashboard como el bot de Telegram
(_gather_metrics, build_report, build_battery_plan_message, etc. se generan
acá una sola vez y las consume también telegram_bot.py). Extraído de
ecoflow_telegram_monitor.py al modularizar el proyecto.

get_dashboard_status() se separó en varias funciones más chicas al mover el
código acá: _dashboard_battery_view/_dashboard_goal_view/_dashboard_staleness_view
juntan los datos crudos (batería, meta, frescura del dato), y
get_dashboard_status() arma el dict final que se serializa a JSON — mismo
resultado que antes para las mismas entradas, solo con las responsabilidades
separadas en piezas más chicas.
"""

import hmac
import http.server
import json
import math
import os
import threading
import time
from urllib.parse import parse_qs
from datetime import datetime, timedelta, timezone

import mqtt_client
import shared_state
import weather
from shared_state import ECOFLOW_READY, SN_DELTA2, TZ, log


def _pick(data: dict, *keys, default=None):
    """Devuelve el primer valor presente entre varias claves posibles del quota map."""
    for key in keys:
        if key in data and data[key] is not None:
            return data[key]
    return default


def get_pv_watts(data: dict):
    # Confirmado con datos reales: mppt.inWatts ya viene directo en watts
    # (mppt.inWatts=501 ~= pd.wattsInSum=500 sin carga AC activa).
    return _pick(data, "mppt.inWatts")


def get_ac_watts(data: dict):
    """Potencia de entrada por corriente (cargador/pared). Campo directo
    confirmado por la doc oficial de EcoFlow (inv.inputWatts = "Charging
    power (W)")."""
    return _pick(data, "inv.inputWatts")


EXTRA_BATTERY_STALE_MINUTES = 5  # sin campos bms_slave.* reales por más de esto = se trata como desconectada
AC_VOLTAGE_THRESHOLD_MV = 50000  # ~50V; AC real ronda 110000-240000 mV, esto solo filtra ausencia/ruido


def get_ac_present(data: dict) -> bool:
    """AC físicamente conectado, sin importar si está cargando, en modo
    paso-directo, o si la batería ya está llena. A diferencia del wattage
    neto (que cae a ~0 en paso-directo y daba falsos "se fue la luz"), esto
    mide el voltaje de entrada del inversor directamente. Campo confirmado
    en la doc oficial de EcoFlow (inv.acInVol)."""
    ac_in_vol = _pick(data, "inv.acInVol")
    return bool(ac_in_vol and ac_in_vol > AC_VOLTAGE_THRESHOLD_MV)


def classify_ac_and_battery_watts(data: dict, pv_w) -> tuple:
    """Devuelve (ac_w, battery_in_w). Si hay AC conectado (confirmado por
    voltaje, no por wattage), ac_w es inv.inputWatts —puede ser 0 en
    paso-directo y sigue siendo AC real—. Si no hay AC, cualquier excedente
    sobre la solar se interpreta como transferencia entre baterías."""
    if get_ac_present(data):
        return (get_ac_watts(data) or 0), 0
    total_in_w = _pick(data, "pd.wattsInSum", default=(pv_w or 0))
    gap = total_in_w - (pv_w or 0)
    return 0, max(0, round(gap))


def get_extra_battery_soc(data: dict):
    """La batería extra no es un dispositivo aparte: sus datos (bms_slave.*)
    vienen incluidos en la misma respuesta de la Delta 2."""
    return _pick(data, "bms_slave.f32ShowSoc", "bms_slave.soc")


def get_min_discharge_soc(data: dict):
    """Límite inferior de descarga configurado en el equipo (0-30 %): al
    llegar ahí la batería deja de entregar. 0 = límite quitado; None = el
    equipo no mandó el campo."""
    return _pick(data, "bms_emsStatus.minDsgSoc")


# Used only when the device does not send its discharge limit.
DEFAULT_DISCHARGE_LIMIT = 15


def effective_discharge_limit(data: dict) -> int:
    """The % the app treats as the battery floor: the device's own discharge
    limit, so there is nothing to configure by hand. 0 is a real value
    (limit removed); the default only covers a missing field."""
    limit = get_min_discharge_soc(data)
    return DEFAULT_DISCHARGE_LIMIT if limit is None else int(round(limit))


def current_min_dsg_soc():
    """Límite de descarga que tiene el equipo ahora (%), o None si aún no se
    conoce (sin fallback al valor por defecto: para avisos hace falta el dato real)."""
    if not ECOFLOW_READY:
        return None
    limit = _gather_metrics(passive=True).get("min_dsg_soc")
    return None if limit is None else int(round(limit))


def _charge_source(pv_w, ac_present, ac_w, system_net_w) -> tuple:
    """(verbo, emoji) de qué está alimentando al sistema (Delta 2 + batería
    extra) en este momento: corriente de la calle > solar (solo o + batería
    si la solar no alcanza) > solo batería. Con AC conectado pero en
    paso-directo (batería llena, ac_w~0) dice "Usando" en vez de "Cargando
    por", porque no está entrando energía neta a la batería aunque el cable
    siga puesto. Usa el neto de TODO el sistema, no solo el de la Delta 2,
    porque la batería que ayuda puede ser la extra."""
    has_solar = bool(pv_w and pv_w > 0)
    if ac_present:
        verb = "Cargando por" if ac_w and ac_w > 0 else "Usando"
        return verb, "🔌"
    battery_helping = system_net_w is not None and system_net_w < 0
    if has_solar and battery_helping:
        return "Usando", "☀️/🔋"
    if has_solar:
        return "Cargando por", "☀️"
    return "Usando", "🔋"


def _battery_flow_emoji(net_w) -> tuple:
    """(emoji_batería, etiqueta, sufijo_texto) según el neto: 🔋 + Carga + 🔌 si
    carga, 🪫 + Descarga si descarga, 🔋 + Carga si no hay flujo."""
    if net_w is None or net_w == 0:
        return "🔋", "Carga", ""
    if net_w > 0:
        return "🔋", "Carga", f" ({round(net_w)} W)"
    return "🪫", "Descarga", f" ({abs(round(net_w))} W)"


# Delta 2 y batería extra son de la misma capacidad, así que el promedio
# simple de sus %SOC es válido: ambas pesan lo mismo en el total.
def _combined_line(soc_delta2, soc_extra, system_net_w) -> str:
    if soc_delta2 is None or soc_extra is None:
        return ""
    avg = round((soc_delta2 + soc_extra) / 2, 1)
    emoji = "🪫" if system_net_w is not None and system_net_w < 0 else "🔋"
    return f"{emoji} *Total del sistema*: *{avg:.1f}%*"


BATTERY_CAPACITY_WH = 1024  # Delta 2 y la batería extra son 1024Wh cada una


def _battery_remain(soc, net_w) -> dict | None:
    """Tiempo estimado por batería individual (Delta 2 o Extra por
    separado, no el combinado): si está cargando, cuánto falta para
    llegar al 100%; si está descargando, cuánto le queda de autonomía.
    Misma estimación lineal que el resto del bot (watts constantes)."""
    if soc is None or net_w is None or net_w == 0:
        return None
    charging = net_w > 0
    target = 100 if charging else 0
    hours = abs(BATTERY_CAPACITY_WH * (target - soc) / 100 / net_w)
    h, m = divmod(int(round(hours * 60)), 60)
    return {"charging": charging, "text": f"{h}h {m}m"}


def _remain_from_net(soc, net_w, num_batteries) -> dict:
    """Autonomía (descargando: hasta 0%) o tiempo a carga completa (cargando:
    hasta 100%) del sistema, lineal con el neto actual. Mismo criterio que
    _time_to_threshold_eta; net 0 -> estable."""
    if net_w is None or net_w == 0:
        return {"stable": True}
    capacity_wh = BATTERY_CAPACITY_WH * num_batteries
    charging_up = net_w > 0
    target = 100 if charging_up else 0
    hours = abs(capacity_wh * (target - soc) / 100 / net_w)
    total_min = int(round(hours * 60))
    h, m = divmod(total_min, 60)
    eta = datetime.now(TZ) + timedelta(minutes=total_min)
    return {"stable": False, "hours": h, "minutes": m, "charging_up": charging_up, "eta": eta.strftime("%H:%M"), "eta_ts": eta.timestamp()}


def _time_to_threshold_eta(soc, net_w, num_batteries, threshold):
    """Datetime estimado (lineal, mismo criterio que pd.remainTime del propio
    dispositivo) en que la carga llega al umbral de batería baja configurado
    del equipo (min_dsg_soc), o None si no aplica (cargando, ya por debajo del umbral, o
    datos faltantes)."""
    if soc is None or net_w is None or net_w >= 0 or soc <= threshold:
        return None
    capacity_wh = BATTERY_CAPACITY_WH * num_batteries
    energy_to_burn_wh = capacity_wh * (soc - threshold) / 100
    hours = energy_to_burn_wh / (-net_w)
    return datetime.now(TZ) + timedelta(hours=hours)


def _discharge_pct_per_h(net_w, num_batteries):
    """Porcentaje de la batería que se gasta por hora con el consumo neto actual
    (mismo criterio lineal que _time_to_threshold_eta), o None si no se descarga.
    Los clientes lo usan para estimar la hora en que se llega a cualquier límite."""
    if net_w is None or net_w >= 0:
        return None
    return (-net_w) / (BATTERY_CAPACITY_WH * num_batteries) * 100


def _time_to_threshold_line(soc, net_w, num_batteries, threshold) -> str:
    eta = _time_to_threshold_eta(soc, net_w, num_batteries, threshold)
    if eta is None:
        return ""
    hours = (eta - datetime.now(TZ)).total_seconds() / 3600
    h, m = divmod(int(round(hours * 60)), 60)
    return f"🪫 ~{h}h {m}m para llegar al {threshold}% (a las {eta.strftime('%H:%M')})"


def _format_elapsed(seconds: float) -> str:
    seconds = max(0, int(seconds))
    hours, rem = divmod(seconds, 3600)
    minutes = rem // 60
    if hours >= 24:
        days, hours = divmod(hours, 24)
        return f"{days}d {hours}h"
    return f"{hours}h {minutes}m"


def _last_ac_line() -> str:
    if not shared_state.LAST_AC_TIMESTAMP:
        return "⚡ Última vez que llegó corriente: sin registro"
    return f"⚡ Última vez que llegó corriente: hace {_format_elapsed(time.time() - shared_state.LAST_AC_TIMESTAMP)}"


def _gather_metrics(passive: bool = False) -> dict:
    """Junta y deriva todos los datos de un vistazo: la usan tanto el informe
    de Telegram como el dashboard web, para no duplicar la lógica de campos
    confiables/no confiables que costó tanto afinar. passive=True lee el
    caché sin pedir un refresh activo (para el dashboard, que consulta muy
    seguido)."""
    data = mqtt_client.get_device_quota_cached(SN_DELTA2) if passive else mqtt_client.get_device_quota(SN_DELTA2)

    def _nf(v):
        return int(v) if v is not None and v > 0 else 0

    soc_delta2 = _pick(data, "bms_bmsStatus.f32ShowSoc", "bms_bmsStatus.soc", "pd.soc", "bmsMaster.soc")
    # Si hace rato que no llega ningún campo bms_slave.* real, la batería
    # extra probablemente se desconectó — el merge de _device_cache no
    # expira solo, así que sin este chequeo quedaría pegada con su último
    # valor conocido (ver _mark_bms_slave_seen). Se trata como ausente en
    # vez de mostrar el fantasma del último dato.
    bms_slave_last_seen = mqtt_client._bms_slave_last_seen.get(SN_DELTA2)
    bms_slave_fresh = bms_slave_last_seen is not None and (time.time() - bms_slave_last_seen) <= EXTRA_BATTERY_STALE_MINUTES * 60
    if bms_slave_fresh:
        soc_extra = get_extra_battery_soc(data)
        extra_in_w = _pick(data, "bms_slave.inputWatts")
        extra_out_w = _pick(data, "bms_slave.outputWatts")
    else:
        soc_extra = None
        extra_in_w = None
        extra_out_w = None
    pv_w = get_pv_watts(data)
    ac_out_w_raw = _pick(data, "inv.outputWatts")
    usb_out_w_raw = (
        (_pick(data, "pd.typec1Watts") or 0)
        + (_pick(data, "pd.typec2Watts") or 0)
        + (_pick(data, "pd.usb1Watts") or 0)
        + (_pick(data, "pd.usb2Watts") or 0)
    )
    car_out_w_raw = _pick(data, "pd.carWatts") or 0
    # pd.wattsOutSum se queda pegado en 0 mientras los canales individuales
    # (inv.outputWatts/typecXWatts/usbXWatts/carWatts) sí reportan salida real
    # — confirmado comparando con la propia app oficial de EcoFlow, que
    # también muestra "Salida: 0 W" arriba pero "CA: 33 W" en el desglose de
    # abajo (mismo dato roto en origen, no un problema de parseo nuestro).
    # Se toma el máximo entre el campo agregado y la suma de canales para no
    # subestimar el consumo real cuando el agregado se atrasa.
    out_w = max(
        _pick(data, "pd.wattsOutSum", default=0),
        (ac_out_w_raw or 0) + usb_out_w_raw + car_out_w_raw,
    )
    # Piso de ruido: por debajo de shared_state.AC_WATTS_THRESHOLD el sensor
    # reporta jitter de unos pocos watts sin que haya carga real conectada —
    # sin este clamp esos watts fantasma se mostraban como consumo/descarga
    # real. Se aplica acá y de nuevo sobre delta2_net_w/system_net_w más abajo
    # (cada uno puede quedar por debajo del piso aun si los crudos que lo
    # componen no lo están).
    if abs(out_w) < shared_state.AC_WATTS_THRESHOLD:
        out_w = 0
    total_in_w = _pick(data, "pd.wattsInSum", default=(pv_w or 0))
    remain_min = _pick(data, "pd.remainTime", "bms_emsStatus.dsgRemainTime")

    # bms_bmsStatus.inputWatts/outputWatts (campo directo de la Delta 2) está
    # confirmado roto (pegado en 0); se deriva el neto de la contabilidad
    # general del sistema en su lugar. Para la batería extra, en cambio,
    # bms_slave.inputWatts/outputWatts SÍ son confiables — verificado en vivo
    # contra logs de producción (carga: inputWatts>0/outputWatts=0; descarga:
    # inputWatts=0/outputWatts>0, nunca los dos activos a la vez).
    delta2_net_w = total_in_w - out_w
    if abs(delta2_net_w) < shared_state.AC_WATTS_THRESHOLD:
        delta2_net_w = 0
    extra_net_w = (extra_in_w or 0) - (extra_out_w or 0) if extra_in_w is not None else None
    system_net_w = delta2_net_w + (extra_net_w or 0)
    if abs(system_net_w) < shared_state.AC_WATTS_THRESHOLD:
        system_net_w = 0
    extra_in_w_nf = _nf(extra_in_w)
    # extra_out_w: descarga bruta de la batería extra (bms_slave.outputWatts),
    # separada de extra_in_w (carga) — alimenta el nodo "Extra" de arriba, que
    # ahora SIEMPRE muestra descarga (no neto). Ver sdd/power-flow-bottom-nodes.
    extra_out_w_nf = _nf(extra_out_w)
    # delta2_charge_w/delta2_discharge_w: la Delta 2 no tiene un campo directo
    # confiable de carga/descarga (bms_bmsStatus.inputWatts/outputWatts está
    # roto, ver comentario arriba), pero delta2_net_w SÍ es confiable (misma
    # cuenta que ya alimenta la fila "Delta 2" en la lista de baterías). Se
    # separa en dos magnitudes no-negativas, mutuamente excluyentes por
    # construcción, para el nodo lateral izquierdo del ring (espejo del nodo
    # "Batería" derecho). Ver sdd/power-flow-bottom-nodes.
    delta2_charge_w = _nf(delta2_net_w if delta2_net_w > 0 else 0)
    delta2_discharge_w = _nf(-delta2_net_w if delta2_net_w < 0 else 0)
    ac_present = get_ac_present(data)
    ac_w, _ = classify_ac_and_battery_watts(data, pv_w)
    source_verb, source_emoji = _charge_source(pv_w, ac_present, ac_w, system_net_w)

    # Si falla la lectura de una de las dos (hueco momentáneo de datos por
    # MQTT), promediar solo con la que sí llegó en vez de perder avg_soc del
    # todo — importa para que el cálculo de la proyección no se quede
    # ciego justo cuando más hace falta.
    if soc_delta2 is not None and soc_extra is not None:
        avg_soc = round((soc_delta2 + soc_extra) / 2, 1)
    elif soc_delta2 is not None:
        avg_soc = soc_delta2
    elif soc_extra is not None:
        avg_soc = soc_extra
    else:
        avg_soc = None

    remain = None
    # Totals use the same capacity and net power as the threshold line below
    # (and as the per-battery times), so "Dura hasta" and "20% a las" always
    # agree. The device's own pd.remainTime is only a fallback: it was seen
    # disagreeing with the real net (10h02 reported vs 11h24 at 164 W).
    if avg_soc is not None:
        net_for_remain = system_net_w if soc_extra is not None else delta2_net_w
        remain = _remain_from_net(avg_soc, net_for_remain, 2 if soc_extra is not None else 1)
    elif total_in_w == out_w:
        remain = {"stable": True}
    elif remain_min:
        hours, minutes = divmod(abs(int(remain_min)), 60)
        # La doc oficial dice que el signo de pd.remainTime basta para saber
        # la dirección, pero en este equipo se confirmó que el campo se queda
        # pegado en un valor viejo mientras el wattage real sigue cambiando
        # (mismo patrón que bms_bmsStatus.inputWatts, que también está roto
        # acá). Volvemos a comparar entrada vs salida, que sí es confiable.
        charging_up = total_in_w > out_w
        eta = datetime.now(TZ) + timedelta(minutes=abs(int(remain_min)))
        remain = {
            "stable": False,
            "hours": hours,
            "minutes": minutes,
            "charging_up": charging_up,
            "eta": eta.strftime("%H:%M"),
            "eta_ts": eta.timestamp(),
        }

    discharge_limit = effective_discharge_limit(data)
    if soc_extra is not None:
        threshold_line = _time_to_threshold_line(avg_soc, system_net_w, 2, discharge_limit)
        threshold_eta = _time_to_threshold_eta(avg_soc, system_net_w, 2, discharge_limit)
        limit_basis_soc, discharge_rate = avg_soc, _discharge_pct_per_h(system_net_w, 2)
    else:
        threshold_line = _time_to_threshold_line(soc_delta2, delta2_net_w, 1, discharge_limit)
        threshold_eta = _time_to_threshold_eta(soc_delta2, delta2_net_w, 1, discharge_limit)
        limit_basis_soc, discharge_rate = soc_delta2, _discharge_pct_per_h(delta2_net_w, 1)

    ports = [
        ("USB-C", _pick(data, "pd.typec1Watts")),
        ("USB-C", _pick(data, "pd.typec2Watts")),
        ("USB-A", _pick(data, "pd.usb1Watts")),
        ("USB-A", _pick(data, "pd.usb2Watts")),
        ("Auto (12V)", _pick(data, "pd.carWatts")),
    ]
    active_ports = [{"name": name, "watts": w} for name, w in ports if w and w > 0]

    ac_out_w = _nf(ac_out_w_raw)
    usb_out_w = _nf(usb_out_w_raw)

    return {
        "soc_delta2": soc_delta2,
        "soc_extra": soc_extra,
        "min_dsg_soc": get_min_discharge_soc(data),
        "discharge_limit": discharge_limit,
        "limit_basis_soc": limit_basis_soc,
        "discharge_pct_per_h": discharge_rate,
        "avg_soc": avg_soc,
        "delta2_net_w": delta2_net_w,
        "extra_net_w": extra_net_w,
        "system_net_w": system_net_w,
        "pv_w": pv_w,
        "ac_w": ac_w,
        "has_ac": ac_present,
        "out_w": out_w,
        "total_in_w": total_in_w,
        "source_verb": source_verb,
        "source_emoji": source_emoji,
        "remain": remain,
        "threshold_line": threshold_line,
        "threshold_eta": threshold_eta,
        "ports": active_ports,
        "ac_out_w": ac_out_w,
        "extra_in_w": extra_in_w_nf,
        "extra_out_w": extra_out_w_nf,
        "usb_out_w": usb_out_w,
        "delta2_charge_w": delta2_charge_w,
        "delta2_discharge_w": delta2_discharge_w,
    }


def _format_report(m: dict) -> str:
    lines = [f"📊 *Informe EcoFlow* · {m['source_verb']} {m['source_emoji']}", ""]

    # 1. Datos del sistema (lo más importante: cuánta carga queda)
    lines.append("📋 *Datos del sistema*")
    delta2_emoji, delta2_label, delta2_suffix = _battery_flow_emoji(m["delta2_net_w"])
    soc_delta2_str = f"{m['soc_delta2']:.1f}" if m["soc_delta2"] is not None else "N/D"
    lines.append(f"{delta2_emoji} Delta 2 — {delta2_label}: *{soc_delta2_str}%*{delta2_suffix}")
    if m["soc_extra"] is not None:
        extra_emoji, extra_label, extra_suffix = _battery_flow_emoji(m["extra_net_w"])
        lines.append(f"{extra_emoji} Batería Extra — {extra_label}: *{m['soc_extra']:.1f}%*{extra_suffix}")
    combined = _combined_line(m["soc_delta2"], m["soc_extra"], m["system_net_w"])
    if combined:
        lines.append(combined)
    lines.append("")

    # 2. Flujo de energía
    lines.append("🔄 *Flujo de energía*")
    lines.append(f"📥 Entrada total: {m['total_in_w']} W")
    lines.append(f"☀️ Entrada solar: {m['pv_w'] if m['pv_w'] is not None else 'N/D'} W")
    lines.append(f"📤 Salida: {m['out_w']} W")
    if m["remain"] and m["remain"]["stable"]:
        lines.append("⚖️ Estable: entra casi lo mismo que sale, ni carga ni descarga neta")
    elif m["remain"]:
        r = m["remain"]
        verb = "para llenarse" if r["charging_up"] else "de autonomía"
        eta_verb = "lleno a las" if r["charging_up"] else "dura hasta las"
        lines.append(f"⏱ ~{r['hours']}h {r['minutes']}m {verb} ({eta_verb} {r['eta']})")
    if m["threshold_line"]:
        lines.append(m["threshold_line"])
    lines.append("")

    # 3. Puertos (solo si hay algo conectado)
    if m["ports"]:
        lines.append("🔗 *Puertos*")
        for p in m["ports"]:
            lines.append(f"  {p['name']}: {p['watts']} W")
        lines.append("")

    # 4. Corriente
    lines.append(f"🔌 ¿Hay corriente?: {'Sí (' + str(m['ac_w']) + ' W)' if m['has_ac'] else 'No'}")
    lines.append(_last_ac_line())

    return "\n".join(lines)


def build_report(m: dict = None) -> str:
    if not ECOFLOW_READY:
        return (
            "📊 *Informe EcoFlow*\n\n"
            "⏳ EcoFlow todavía no está configurado (esperando ACCESS_KEY/SECRET_KEY "
            "de developer.ecoflow.com). Avisá cuando estén listas."
        )
    if m is None:
        try:
            m = _gather_metrics()
        except Exception as exc:
            log.exception("Error consultando la Delta 2")
            return f"📊 *Informe EcoFlow*\n\n⚠️ Error al consultar la Delta 2: {exc}"
    return _format_report(m)


# --- Plan de batería: mensaje aparte del informe, cada 30 min entre 6:00 y
# 19:30, que dice la meta de batería del bloque horario actual y si, con el
# ritmo real de entrada/salida del sistema (system_net_w), se va a cumplir
# (la noche solo se consulta por /cargas, el timer automático no manda
# mensajes fuera de esa ventana).
_LOAD_SCHEDULE = [
    {"start": 6 * 60, "end": 7 * 60, "label": "6:00–7:00 AM",
     "battery_goal": "Sin sol aún, ~-2%"},
    {"start": 7 * 60, "end": 9 * 60, "label": "7:00–9:00 AM",
     "battery_goal": "Sube lento con el primer sol"},
    {"start": 9 * 60, "end": 12 * 60, "label": "9:00 AM–12:00 PM",
     "battery_goal": "~55-60% al mediodía"},
    {"start": 12 * 60, "end": 15 * 60, "label": "12:00–3:00 PM",
     "battery_goal": "65–75% a las 3 PM"},
    {"start": 15 * 60, "end": 16 * 60 + 30, "label": "3:00–4:30 PM",
     "battery_goal": "Mantener con el sol restante"},
    {"start": 16 * 60 + 30, "end": 18 * 60 + 30, "label": "4:30–6:30 PM",
     "battery_goal": "Cerca del 100% si se mantuvo solo con internet"},
    {"start": 18 * 60 + 30, "end": 19 * 60 + 30, "label": "6:30–7:30 PM",
     "battery_goal": "Cerrar el día en 100%"},
    {"start": 19 * 60 + 30, "end": 24 * 60, "label": "7:30 PM–12:00 AM",
     "battery_goal": "Bajando controlado"},
    {"start": 0, "end": 6 * 60, "label": "12:00–6:00 AM",
     "battery_goal": "Amanecer con 15%+"},
]


def _current_load_block(now=None) -> dict:
    now = now or datetime.now(TZ)
    minute_of_day = now.hour * 60 + now.minute
    for block in _LOAD_SCHEDULE:
        if block["start"] <= minute_of_day < block["end"]:
            return block
    return None


def build_battery_plan_message(m: dict = None) -> str:
    """Plan de batería del bloque horario actual: la meta (battery_goal) y,
    si hay datos, la proyección al próximo checkpoint según el ritmo real de
    entrada/salida del sistema (system_net_w). Devuelve "" fuera de los
    bloques definidos en _LOAD_SCHEDULE."""
    block = _current_load_block()
    if block is None:
        return ""
    now = datetime.now(TZ)
    if m is None:
        m = _gather_metrics()
    avg_soc_str = f"{m['avg_soc']:.1f}%" if m["avg_soc"] is not None else "N/D"
    lines = [
        f"🔆 *Horario:* {block['label']}",
        f"🎯 Meta: {block['battery_goal']} (ahora {avg_soc_str})",
    ]
    proj = _project_to_checkpoint(now, m["avg_soc"], m["system_net_w"])
    if proj:
        proj_label, proj_floor, proj_pct = proj
        if proj_pct >= proj_floor:
            lines.append(f"✅ SE VA A CUMPLIR la meta: proyectás {proj_pct:.0f}% para {proj_label} (meta {proj_floor}%+)")
        else:
            lines.append(f"⚠️ NO SE VA A CUMPLIR la meta: proyectás {proj_pct:.0f}% para {proj_label} (meta {proj_floor}%+)")
    weak_charge = _weak_charge_note(m["pv_w"], m["delta2_net_w"], m["extra_net_w"])
    if weak_charge:
        lines.append(weak_charge)
    return "\n".join(lines)


WEAK_CHARGE_MIN_PV_W = 100  # sol mínimo para que tenga sentido evaluar el ritmo de carga
WEAK_CHARGE_RATE_W = 30  # por debajo de esto, con sol disponible, se considera carga débil


def _weak_charge_note(pv_w, delta2_net_w, extra_net_w):
    """La prioridad real es la carga en sí (sin carga no hay nada que
    gestionar) — esto chequea si la batería externa está cargando a buen
    ritmo cuando hay sol de sobra, no solo si el signo es positivo. Una
    batería que "carga" a +5 W con 300 W de sol disponible tiene un
    problema real (mala conexión, límite del BMS, etc.) que el
    total/promedio combinado no deja ver."""
    if pv_w is None or pv_w < WEAK_CHARGE_MIN_PV_W:
        return None
    if extra_net_w is not None and 0 < extra_net_w < WEAK_CHARGE_RATE_W:
        return "🐌 Carga débil de la batería externa"
    return None


# --- Alerta dinámica de proyección: a diferencia del mensaje de /cargas (que
# describe el plan), esto analiza el ritmo de descarga actual y proyecta si la
# batería va a llegar por debajo de la meta del próximo checkpoint del plan
# (15% al amanecer, 20% a las 9 AM, ~55-60% al mediodía, 65-75% a las 3 PM,
# 100% al cierre del día — este último solo es realista con internet
# nomás). Los
# checkpoints son cíclicos: si ya pasaron todos los de hoy,
# se proyecta contra el primero de mañana (el amanecer), cruzando la
# medianoche — así de 8 PM en adelante el mensaje evalúa si vas a sobrevivir
# la noche, no se queda mudo hasta el mediodía siguiente. Avisa ANTES de que
# pase, no cuando ya se descontroló. Chequea más seguido que el mensaje de
# 30 min para reaccionar rápido a caídas bruscas.
BATTERY_CHECKPOINTS = [
    (6 * 60, 15, "el amanecer"),
    (9 * 60, 20, "las 9:00 AM"),
    (12 * 60, 55, "el mediodía"),
    (15 * 60, 65, "las 3:00 PM"),
    (19 * 60 + 30, 100, "el cierre del día (7:30 PM)"),
]  # ordenados por hora del día — el orden importa para _next_checkpoint. El
# checkpoint de las 9 AM coincide con el cierre del bloque del plan de
# batería de esa franja — así la proyección de /cargas siempre habla del
# mismo horizonte que el período que se está mostrando, en vez de saltar
# directo al mediodía y generar confusión (ej. "estamos en el período de
# hasta las 9 pero dice que para el mediodía"). El
# 100% del cierre solo es realista si te mantenés en internet nomás
# (cualquier otro consumo se come el excedente que hace falta para juntar
# esa carga) — confirmado con el usuario, no es un objetivo válido bajo uso
# mixto normal.


def _next_checkpoint(now):
    minute_of_day = now.hour * 60 + now.minute
    for cp_min, floor, label in BATTERY_CHECKPOINTS:
        if minute_of_day < cp_min:
            return cp_min, floor, label
    # ya pasaron todos los de hoy: el próximo es el primero de mañana (el amanecer)
    return BATTERY_CHECKPOINTS[0]


def _project_to_checkpoint(now, avg_soc, system_net_w):
    """Proyecta el %SOC combinado (Delta 2 + batería extra) en el próximo
    checkpoint del plan al ritmo de descarga actual. Devuelve
    (label, floor, projected) o None si falta algún dato. El cálculo de
    horas restantes cruza la medianoche si el checkpoint es de mañana (ej.
    el amanecer, evaluado desde la noche anterior). Lo usan tanto la alerta
    dinámica como la línea de proyección del mensaje de /cargas."""
    cp = _next_checkpoint(now)
    if cp is None or avg_soc is None or system_net_w is None:
        return None
    cp_min, floor, label = cp
    minute_of_day = now.hour * 60 + now.minute
    minutes_left = (cp_min - minute_of_day) % (24 * 60)
    hours_left = minutes_left / 60
    capacity_wh = BATTERY_CAPACITY_WH * 2
    projected = avg_soc + (system_net_w * hours_left) / capacity_wh * 100
    return label, floor, max(0.0, min(100.0, projected))


_checkpoint_logged_for = {}  # {cp_min: date} último día que ya se dejó constancia de ese checkpoint


def _log_checkpoint_result(now, avg_soc) -> None:
    """Deja constancia en los logs de Railway (no manda nada a Telegram) de
    si cada checkpoint del plan se cumplió o no apenas pasa su horario, y
    por cuántos puntos — para tener un registro histórico sin depender de
    revisar los mensajes uno por uno. Se ejecuta en la misma cadencia que
    el chequeo de proyección (cada PROJECTION_CHECK_MINUTES), así que basta
    con loguear una vez por checkpoint/día apenas su hora cae dentro de esa
    ventana."""
    if avg_soc is None:
        return
    minute_of_day = now.hour * 60 + now.minute
    today = now.date()
    for cp_min, floor, label in BATTERY_CHECKPOINTS:
        if cp_min <= minute_of_day < cp_min + 10 and _checkpoint_logged_for.get(cp_min) != today:
            diff = avg_soc - floor
            if diff >= 0:
                log.info("Checkpoint '%s' CUMPLIDO: %.1f%% (meta %d%%+, sobró %.1f pts)", label, avg_soc, floor, diff)
            else:
                log.info("Checkpoint '%s' NO CUMPLIDO: %.1f%% (meta %d%%+, faltaron %.1f pts)", label, avg_soc, floor, -diff)
            _checkpoint_logged_for[cp_min] = today


def build_combined_message() -> str:
    """Junta el informe detallado y el plan de batería en un solo mensaje
    de Telegram — antes eran dos timers separados que mandaban dos mensajes
    casi al mismo minuto, con contenido parecido (batería, entrada/salida)
    aunque no idéntico. Un solo envío, más fácil de leer de una. Lee
    _gather_metrics() UNA sola vez y se la pasa a ambas partes — antes cada
    una hacía su propia lectura por separado, el doble de consultas a la
    Delta 2 para un mismo mensaje y con riesgo de números levemente
    distintos entre secciones si el dato cambiaba en el medio."""
    if not ECOFLOW_READY:
        return build_report()
    try:
        m = _gather_metrics()
    except Exception as exc:
        log.exception("Error consultando la Delta 2")
        return f"📊 *Informe EcoFlow*\n\n⚠️ Error al consultar la Delta 2: {exc}"
    report = build_report(m)
    cargas = build_battery_plan_message(m)
    if not cargas:
        return report
    return report + "\n\n➖➖➖➖➖➖➖➖➖➖\n\n" + cargas


# --- Dashboard web: la misma info que el bot, en vivo, sin tener que pedirla ---
PORT = int(os.environ.get("PORT", "8080"))


def _dashboard_battery_view(m: dict) -> dict:
    """Parte de get_dashboard_status que solo junta datos crudos de batería
    (remain de cada una, ETA de carga/descarga) a partir de las métricas ya
    calculadas por _gather_metrics — separado del armado del dict final para
    que cada pieza tenga una sola responsabilidad."""
    percent = m["avg_soc"] if m["avg_soc"] is not None else m["soc_delta2"]
    delta2_remain = _battery_remain(m["soc_delta2"], m["delta2_net_w"])
    extra_remain = _battery_remain(m["soc_extra"], m["extra_net_w"])

    eta_text = None
    eta_ok = None
    eta_ts = None
    remain_duration = None
    is_stable = bool(m["remain"] and m["remain"]["stable"])
    if is_stable:
        remain_duration = "—"
    elif m["remain"]:
        r = m["remain"]
        eta_ok = r["charging_up"]
        eta_ts = r["eta_ts"]
        eta_text = f"Llena a las {r['eta']}" if eta_ok else f"Dura hasta las {r['eta']}"
        remain_duration = f"{r['hours']}h {r['minutes']}m"

    return {
        "percent": percent,
        "delta2_remain": delta2_remain,
        "extra_remain": extra_remain,
        "eta_text": eta_text,
        "eta_ok": eta_ok,
        "eta_ts": eta_ts,
        "remain_duration": remain_duration,
    }


def _dashboard_goal_view(m: dict, now) -> dict:
    """Parte de get_dashboard_status que junta la proyección de meta del
    próximo checkpoint (mismo cálculo que la alerta dinámica de batería,
    ver _project_to_checkpoint) para mostrarla en el aro del dashboard."""
    goal_label = goal_floor = goal_projected = goal_met = None
    proj = _project_to_checkpoint(now, m["avg_soc"], m["system_net_w"])
    if proj:
        goal_label, goal_floor, goal_projected = proj
        goal_met = goal_projected >= goal_floor
    return {
        "goal_label": goal_label,
        "goal_floor": goal_floor,
        "goal_projected": goal_projected,
        "goal_met": goal_met,
    }


def _dashboard_staleness_view() -> dict:
    """Parte de get_dashboard_status que junta la frescura real de la
    telemetría MQTT (ver mqtt_client._mqtt_staleness, mismo criterio que
    watchdog_timer), no solo "el fetch HTTP al propio servidor respondió".
    Sin esto el dashboard mostraba "conectado" con MQTT caído hace horas,
    porque el HTTP local seguía respondiendo con el último cache guardado."""
    is_stale, stale_minutes = mqtt_client._mqtt_staleness()
    stale_minutes = round(stale_minutes, 1) if stale_minutes is not None else None
    return {"stale": is_stale, "stale_minutes": stale_minutes}


def _client_now(utc_offset_min):
    """Hora del cliente: la app manda el offset UTC de su móvil (minutos al
    este de UTC) para que el plan y el reloj sigan la hora real del usuario
    aunque la base de zonas del servidor no coincida (ej. Cuba sin cambio de
    horario). Sin offset válido, cae a TZ."""
    if utc_offset_min is None or not -14 * 60 <= utc_offset_min <= 14 * 60:
        return datetime.now(TZ)
    return datetime.now(timezone(timedelta(minutes=utc_offset_min)))


def _learn_ac_charge_w(has_ac, ac_w) -> float:
    """Velocidad de carga por AC a usar en el plan: el pico de vatios medido
    mientras entraba AC que no es de la calle (la planta), o `AC_CHARGE_W` si
    aún no hay medición. Ignora lecturas bajas (arranque o ruido)."""
    if (
        has_ac
        and shared_state.AC_ORIGIN != "grid"
        and ac_w is not None
        and ac_w >= 300
        and ac_w > (shared_state.LEARNED_AC_CHARGE_W or 0)
    ):
        shared_state.LEARNED_AC_CHARGE_W = round(ac_w / 10) * 10
        shared_state._save_persisted_state()
    return shared_state.LEARNED_AC_CHARGE_W or shared_state.AC_CHARGE_W


LOAD_EMA_CAP = 3000
LOAD_SAVE_INTERVAL_S = 600
LOAD_MIN_SAMPLES = 30
LOAD_MIN_NIGHT_HOURS = 4
_last_load_save = 0.0


def _record_load(load_by_hour, hour, out_w) -> None:
    """Actualiza el bucket de la hora con una media móvil exponencial
    (avg += (w - avg) / min(n + 1, 3000)). Ignora out_w None."""
    if out_w is None:
        return
    key = str(int(hour))
    b = load_by_hour.get(key)
    if not b:
        b = {"avg": float(out_w), "n": 0}
        load_by_hour[key] = b
    n = min(int(b.get("n", 0)) + 1, LOAD_EMA_CAP)
    b["avg"] = float(b.get("avg", 0.0)) + (float(out_w) - float(b.get("avg", 0.0))) / n
    b["n"] = n


def _maybe_save_load(now_ts=None) -> bool:
    """Guarda en disco como mucho una vez cada 10 minutos."""
    global _last_load_save
    now_ts = time.time() if now_ts is None else now_ts
    if now_ts - _last_load_save < LOAD_SAVE_INTERVAL_S:
        return False
    _last_load_save = now_ts
    shared_state._save_persisted_state()
    return True


def _expected_night_load_w(load_by_hour, current_out_w):
    """Consumo medio esperado en la noche silenciosa (22:00 a 08:00): media de
    `avg` de las horas con n >= 30; con menos de 4 horas aprendidas cae a la
    salida actual. Mínimo 1 W."""
    start, end = shared_state.PLANT_QUIET_START_HOUR, shared_state.PLANT_QUIET_END_HOUR
    hours = list(range(start, 24)) + list(range(0, end))
    avgs = []
    for h in hours:
        b = load_by_hour.get(str(h))
        if b and int(b.get("n", 0)) >= LOAD_MIN_SAMPLES:
            avgs.append(float(b["avg"]))
    if len(avgs) < LOAD_MIN_NIGHT_HOURS:
        return current_out_w
    return max(1.0, sum(avgs) / len(avgs))


def _plant_plan(now_local, soc_pct, out_w, has_ac, capacity_wh, reserve_pct, charge_w, ac_origin="unclassified", night_load_w=None):
    """Plan nocturno de la planta: cuándo encenderla y cuántos minutos para
    llegar a las 08:00 (cuando la planta vuelve a poder usarse) con la reserva,
    sin correr después de las 22:00. Devuelve el dict de `plant_plan` o None
    (sin dato, con AC de la calle, antes de las 08:00 o en horas silenciosas).
    La hora de inicio se ancla a las 22:00 (no depende de `now`) para que no
    salte con cada lectura. `target_pct` es un umbral fijo: el % con el que
    se llega a las 08:00 con la reserva si se tiene al empezar el silencio
    (22:00), con el consumo nocturno esperado; None cuando ni una batería
    llena alcanza (`short`). Con AC de la planta (`ac_origin == "plant"`) el
    plan sigue vivo mientras carga."""
    if soc_pct is None or out_w is None or out_w < 1 or charge_w <= out_w:
        return None
    load_w = max(1.0, night_load_w) if night_load_w is not None else out_w
    running = bool(has_ac) and ac_origin == "plant"
    if has_ac and not running:
        return None
    if now_local.hour < shared_state.PLANT_PLAN_FROM_HOUR:
        return None
    if now_local.hour >= shared_state.PLANT_QUIET_START_HOUR or now_local.hour < shared_state.PLANT_QUIET_END_HOUR:
        return None
    quiet = now_local.replace(hour=shared_state.PLANT_QUIET_START_HOUR, minute=0, second=0, microsecond=0)
    dawn = (now_local + timedelta(days=1)).replace(hour=shared_state.PLANT_QUIET_END_HOUR, minute=0, second=0, microsecond=0)
    hours_to_dawn = (dawn - now_local).total_seconds() / 3600
    plan = {"kind": None, "start_ts": None, "minutes": None, "target_pct": None, "end_pct": None, "until_ts": None}
    # Not even a full battery at 22:00 lasts the whole quiet period: say until when.
    quiet_h = (dawn - quiet).total_seconds() / 3600
    if reserve_pct + load_w * quiet_h / capacity_wh * 100 > 100:
        plan["kind"] = "short"
        lasts_h = (100 - reserve_pct) / 100 * capacity_wh / load_w
        plan["until_ts"] = (quiet + timedelta(hours=lasts_h)).timestamp()
        return plan
    # Fixed threshold: % that is enough to reach dawn if it is there at 22:00.
    plan["target_pct"] = round(reserve_pct + load_w * quiet_h / capacity_wh * 100, 1)
    required_pct = reserve_pct + load_w * hours_to_dawn / capacity_wh * 100
    need_wh = (required_pct - soc_pct) / 100 * capacity_wh
    if need_wh <= 0:
        plan["kind"] = "not_needed"
        plan["end_pct"] = round(max(0.0, soc_pct - load_w * hours_to_dawn / capacity_wh * 100), 1)
        return plan
    minutes = max(5, math.ceil(need_wh / charge_w * 60 / 5) * 5)
    start = quiet - timedelta(minutes=max(60, minutes))
    # If the battery would hit the reserve before that anchored start, the
    # plant has to run sooner: from now on.
    runway_h = max(0.0, soc_pct - reserve_pct) / 100 * capacity_wh / load_w
    start = min(start, now_local + timedelta(hours=runway_h))
    if running:
        start = now_local
    if now_local < start:
        plan["kind"] = "plan"
        plan["start_ts"] = start.timestamp()
    else:
        slack_min = (quiet - now_local).total_seconds() / 60 - minutes
        if slack_min < 0:
            plan["kind"] = "no_time"
            return plan
        plan["kind"] = "urgent" if slack_min < 15 else "now"
    plan["minutes"] = minutes
    return plan


def _sphere_state(now_local, soc_pct, in_w, out_w, capacity_wh, reserve_pct, night_load_w=None):
    """Estado de la esfera de batería de la app.

    - "charging": entra más de lo que sale (AC o sol): la batería está subiendo.
    - "at_risk": no carga y, al ritmo de consumo nocturno esperado, la batería
      NO llega a las 08:00 con la reserva (esfera toda amarilla).
    - "ok": no carga pero sí llega a las 08:00 con la reserva.
    La proyección supone que no entra nada más hasta el amanecer (peor caso).
    `dawn_pct` es el % proyectado a las 08:00 (None si está cargando).
    Devuelve None sin datos suficientes."""
    if soc_pct is None or out_w is None:
        return None
    base = {"state": None, "dawn_pct": None, "reserve_pct": reserve_pct}
    if (in_w or 0) > out_w:
        base["state"] = "charging"
        return base
    # A full battery is visually healthy even when the charger is only
    # balancing the current load (input equals output). Do not show a full
    # yellow warning sphere for a battery that cannot discharge further.
    if soc_pct >= 100:
        base["state"] = "ok"
        return base
    dawn = now_local.replace(hour=shared_state.PLANT_QUIET_END_HOUR, minute=0, second=0, microsecond=0)
    if dawn <= now_local:
        dawn += timedelta(days=1)
    hours = (dawn - now_local).total_seconds() / 3600
    load_w = max(1.0, night_load_w) if night_load_w is not None else max(1.0, out_w)
    projected = max(0.0, soc_pct - load_w * hours / capacity_wh * 100)
    base["dawn_pct"] = round(projected, 1)
    base["state"] = "ok" if projected >= reserve_pct else "at_risk"
    return base


def get_dashboard_status(utc_offset_min=None) -> dict:
    if not ECOFLOW_READY:
        return {"ready": False, "error": "EcoFlow todavía no está configurado"}
    try:
        m = _gather_metrics(passive=True)
    except Exception as exc:
        return {"ready": False, "error": str(exc)}

    now = _client_now(utc_offset_min)
    battery_view = _dashboard_battery_view(m)
    goal_view = _dashboard_goal_view(m, now)
    staleness_view = _dashboard_staleness_view()

    charge_w = _learn_ac_charge_w(m["has_ac"], m["ac_w"])
    night_load_w = _expected_night_load_w(shared_state.LOAD_BY_HOUR, m["out_w"])

    return {
        "ready": True,
        "percent": battery_view["percent"],
        "soc_delta2": m["soc_delta2"],
        "soc_extra": m["soc_extra"],
        "min_dsg_soc": m["min_dsg_soc"],
        "limit_basis_soc": m["limit_basis_soc"],
        "discharge_pct_per_h": m["discharge_pct_per_h"],
        "source_verb": m["source_verb"],
        "source_emoji": m["source_emoji"],
        "pv_w": m["pv_w"] or 0,
        "ac_w": m["ac_w"] or 0,
        "delta2_net_w": round(m["delta2_net_w"]) if m["delta2_net_w"] is not None else None,
        "extra_net_w": round(m["extra_net_w"]) if m["extra_net_w"] is not None else None,
        "delta2_remain": battery_view["delta2_remain"],
        "extra_remain": battery_view["extra_remain"],
        "has_ac": m["has_ac"],
        # Clima y horas de sol para el fondo "cielo" de la app. None mientras no
        # haya datos (arranque, WEATHER_ENABLED=false); nunca bloquea el pedido.
        "sky": weather.get_sky(),
        "sphere": _sphere_state(
            now,
            battery_view["percent"],
            m["total_in_w"],
            m["out_w"],
            BATTERY_CAPACITY_WH * 2,
            m["discharge_limit"],
            night_load_w,
        ),
        "plant_plan": _plant_plan(
            now,
            battery_view["percent"],
            m["out_w"],
            m["has_ac"],
            BATTERY_CAPACITY_WH * 2,
            m["discharge_limit"],
            charge_w,
            shared_state.AC_ORIGIN,
            night_load_w,
        ),
        "in_w": m["total_in_w"],
        "out_w": m["out_w"],
        "eta_text": battery_view["eta_text"],
        "eta_ts": battery_view["eta_ts"],
        "eta_ok": battery_view["eta_ok"],
        "remain_duration": battery_view["remain_duration"],
        "threshold_text": m["threshold_line"].replace("🪫 ", "") if m["threshold_line"] else None,
        # Versión corta ("20% a las 17:30", mismo estilo que "Llena a las")
        # para mostrar adentro del aro, sin repetir la duración que ya
        # muestra "Tiempo restante" arriba.
        "threshold_short": (
            f"{m['discharge_limit']}% a las {m['threshold_eta'].strftime('%H:%M')}" if m["threshold_eta"] else None
        ),
        "threshold_ts": m["threshold_eta"].timestamp() if m["threshold_eta"] else None,
        "threshold_pct": m["discharge_limit"],
        # Where the AC comes from, as marked by the user in the app. Detection
        # never waits for it (has_ac is by voltage); this is only a label.
        "ac_origin": shared_state.AC_ORIGIN,
        "grid_out": shared_state.GRID_OUT,
        "last_ac_text": _last_ac_line().replace("⚡ ", ""),
        # Versión corta ("hace 3h 20m") para mostrar pegada al nodo AC del
        # diagrama. Con AC presente, cuánto hace que llegó (LAST_AC_TIMESTAMP);
        # con AC ausente, cuánto hace que se fue (OUTAGE_START_TIMESTAMP) —
        # antes esto mostraba siempre LAST_AC_TIMESTAMP, así que en medio de
        # un corte reciente seguía mostrando la duración de la conexión
        # anterior (ej. "hace 1d") en vez de hace cuánto se fue la luz.
        "last_ac_short": (
            f"hace {_format_elapsed(time.time() - shared_state.LAST_AC_TIMESTAMP)}"
            if m["has_ac"] and shared_state.LAST_AC_TIMESTAMP
            else f"hace {_format_elapsed(time.time() - shared_state.OUTAGE_START_TIMESTAMP)}"
            if not m["has_ac"] and shared_state.OUTAGE_START_TIMESTAMP
            else None
        ),
        "ports": m["ports"],
        "ac_out_w": m["ac_out_w"] or 0,
        "extra_in_w": m["extra_in_w"] or 0,
        "extra_out_w": m["extra_out_w"] or 0,
        "usb_out_w": m["usb_out_w"] or 0,
        "delta2_charge_w": m["delta2_charge_w"] or 0,
        "delta2_discharge_w": m["delta2_discharge_w"] or 0,
        "updated_at": now.strftime("%H:%M:%S"),
        "updated_ts": now.timestamp(),
        "stale": staleness_view["stale"],
        "stale_minutes": staleness_view["stale_minutes"],
        "goal_label": goal_view["goal_label"],
        "goal_floor": goal_view["goal_floor"],
        "goal_projected": goal_view["goal_projected"],
        "goal_met": goal_view["goal_met"],
    }


DASHBOARD_HTML = """<!doctype html>
<html lang="es">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, maximum-scale=1">
<title>EcoFlow</title>
<style>
  * { box-sizing: border-box; }
  :root { --ease-out: cubic-bezier(0.23, 1, 0.32, 1); }
  body {
    margin: 0; min-height: 100vh; background: #0b0f14; color: #f5f5f5;
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
    display: flex; flex-direction: column; align-items: center; padding: 20px 16px 32px;
  }
  .io-row {
    width: 100%; max-width: 380px; display: flex; justify-content: space-between;
    align-items: flex-start; margin-bottom: 12px;
  }
  .io-col .io-label { font-size: 13px; color: #6b7684; transition: color 200ms var(--ease-out); display: flex; align-items: center; gap: 4px; }
  .io-col.out .io-label { justify-content: flex-end; }
  .io-col .io-label.active { color: #4ade80; }
  .io-col.out .io-label.active { color: #f87171; }
  .io-svg { flex-shrink: 0; }
  .io-col .io-value { font-size: 20px; font-weight: 600; margin-top: 2px; font-variant-numeric: tabular-nums; }
  .io-col.out { text-align: right; }
  .io-center { text-align: center; padding-top: 4px; }
  .io-center .verb { font-size: 13px; color: #9aa4af; }
  .io-center .emoji { font-size: 22px; margin-top: 2px; }
  .icons-row { width: 100%; max-width: 380px; display: flex; justify-content: space-around; margin-bottom: 14px; }
  .icon-item { display: flex; flex-direction: column; align-items: center; width: 84px; }
  .icon-name { font-size: 10px; color: #6b7684; margin-top: 2px; letter-spacing: .3px; text-transform: uppercase; }
  .icon-note { font-size: 10px; color: #6b7684; margin-top: 1px; }
  .icon-circle {
    width: 52px; height: 52px; border-radius: 50%; background: #1c232b;
    display: flex; align-items: center; justify-content: center; font-size: 22px;
    transition: background-color 200ms var(--ease-out);
  }
  .icon-circle.charging { background-color: #14351f; }
  .icon-circle.discharging { background-color: #3a1616; }
  .icon-watts { font-size: 12px; color: #9aa4af; margin-top: 5px; font-variant-numeric: tabular-nums; }
  .icon-dir { font-size: 11px; margin-top: 1px; transition: color 200ms var(--ease-out); }
  .icon-dir.charging { color: #4ade80; }
  .icon-dir.discharging { color: #f87171; }
  .batt-icon { display: inline-flex; align-items: center; transition: color 200ms var(--ease-out); }
  .batt-icon.batt-green { color: #4ade80; }
  .batt-icon.batt-red { color: #f87171; }
  .batt-icon.batt-gray { color: #6b7684; }
  /* RING SIZE: restored to the original 240px (was shrunk to 190px in an
     earlier batch to make horizontal room for the lateral battery node,
     back when that node lived in a shared flex row beside the ring). Now
     that the lateral node is an absolutely-positioned overlay (see
     .lateral-overlay below) that consumes ZERO layout width, the ring no
     longer needs to give anything up — restored to 240px, and
     .pct/.pct-sub/.dur font sizes below are scaled back up proportionally
     (reversing the earlier x0.79 shrink) to match. */
  .ring-wrap { position: relative; width: 240px; height: 240px; flex-shrink: 0; margin: 6px 0 0; }
  /* The ring is centered ON ITS OWN via the body's flex column
     (align-items:center) — same simple centering the AC/Solar and CA/USB
     rows rely on. It is NOT wrapped in a shared flex row with the lateral
     battery node anymore (that composite-centering approach made the ring
     look off-center relative to the rows above/below it, since the extra
     width lived only on one side). The battery node instead overlays out
     via .lateral-overlay, anchored to .ring-wrap's own box (position:
     relative) but positioned absolute so it doesn't affect centering. */
  .flow-top-wrap { position: relative; width: 300px; max-width: 100%; margin: 0 auto 4px; padding-bottom: 122px; }
  .flow-bottom-wrap { position: relative; width: 300px; max-width: 100%; margin: 0 auto 0; padding-top: 122px; }
  .flow-connectors { position: absolute; left: 0; width: 100%; height: 130px; pointer-events: none; top: 0; }
  .flow-connectors.top { top: auto; bottom: 0; }
  .flow-overlay {
    fill: none; stroke: #4ade80; stroke-width: 2; stroke-linecap: round;
    stroke-dasharray: 6 10; opacity: 0; transition: opacity 200ms var(--ease-out);
  }
  #flow-ac-out.flow-overlay, #flow-usb-out.flow-overlay, #flow-lateral-discharge.flow-overlay, #flow-delta2-discharge.flow-overlay { stroke: #f87171; }
  .flow-overlay.active { opacity: 1; animation: flow-dash 1.1s linear infinite; }
  @keyframes flow-dash { to { stroke-dashoffset: -16; } }
  /* width:300px + max-width:100% (NOT a fixed 300px) so these rows shrink
     on real narrow viewports instead of silently overflowing past the
     visible edge — same responsive pattern already used by
     .flow-top-wrap/.flow-bottom-wrap above. */
  .icons-row.top { width: 300px; max-width: 100%; margin: 0 auto; margin-bottom: 0; }
  .icons-row.bottom { width: 300px; max-width: 100%; margin: 0 auto; margin-bottom: 0; }
  /* .lateral-overlay anchors at the ring's own right edge, vertical
     midpoint (left:240px = ring width, top:120px = half of ring height).
     width/height:0 so it consumes NO layout space of its own — it's a
     pure positioning origin for its two absolutely/statically-flowed
     children (the hook SVG + the battery icon-item below it). See the
     full GEOMETRY SPEC + fit-check arithmetic in the HTML comment above
     .ring-wrap below. */
  .lateral-overlay { position: absolute; left: 240px; top: 120px; width: 0; height: 0; }
  .lateral-overlay .icon-item.lateral-icon { position: absolute; left: 34px; top: 18px; }
  /* .lateral-overlay-left: exact x-mirror of .lateral-overlay above, for the
     Delta 2's own charge/discharge (as opposed to the extra/expansion
     battery on the right). Anchored at the ring's LEFT edge, same vertical
     midpoint (left:0px instead of left:240px = ring width). The hook SVG
     inside uses negative local x coordinates (mirrored path, see the HTML
     GEOMETRY SPEC comment above .ring-wrap) rendered via overflow:visible
     (no viewBox change needed). The icon is positioned at left:-90px
     (mirror of the right side's left:34px..90px span: 34+56=90 far edge on
     the right becomes -90..-34 on the left, i.e. left:-90px, same width). */
  .lateral-overlay-left { position: absolute; left: 0px; top: 120px; width: 0; height: 0; }
  .lateral-overlay-left .icon-item.lateral-icon { position: absolute; left: -90px; top: 18px; }
  .flow-connectors.lateral { width: 64px; height: 40px; overflow: visible; display: block; }
  .flow-connectors.lateral .flow-overlay {
    stroke-dasharray: 3 4; stroke-linecap: butt; stroke-width: 2.5;
    animation-name: flow-dash-lateral !important;
    animation-duration: 0.96s !important;
  }
  #flow-lateral-charge, #flow-lateral-discharge { stroke-width: 2.5; }
  @keyframes flow-dash-lateral { to { stroke-dashoffset: -14; } }
  /* Compact variant of .icon-item, used ONLY by the lateral battery node.
     Narrower (56px vs 84px) with a smaller circle/text so the overlay's
     own icon footprint stays small — see fit-check arithmetic in the
     GEOMETRY SPEC comment above .ring-wrap in the HTML below. */
  .icon-item.lateral-icon { width: 56px; }
  .icon-item.lateral-icon .icon-circle { width: 40px; height: 40px; font-size: 17px; }
  .icon-item.lateral-icon .icon-watts { font-size: 11px; margin-top: 3px; }
  .icon-item.lateral-icon .icon-name { font-size: 9px; }
  .ring {
    width: 100%; height: 100%; border-radius: 50%;
    background: conic-gradient(var(--ring-color, #22c55e) calc(var(--pct, 0) * 1%), #1c232b 0);
    display: flex; align-items: center; justify-content: center;
    transition: background 250ms var(--ease-out);
  }
  .ring-inner {
    width: 80%; height: 80%; border-radius: 50%; background: #0b0f14;
    display: flex; flex-direction: column; align-items: center; justify-content: center;
  }
  .pct { font-size: 48px; font-weight: 700; line-height: 1; font-variant-numeric: tabular-nums; }
  .pct-sub { font-size: 14px; color: #9aa4af; margin-top: 6px; text-align: center; }
  .pct-sub .dur { font-size: 23px; color: #e5e7eb; font-weight: 700; margin-top: 2px; font-variant-numeric: tabular-nums; }
  .pct-eta { font-size: 13px; font-weight: 600; margin-top: 4px; }
  .pct-eta.eta-ok { color: #4ade80; }
  .pct-eta.eta-warn { color: #f87171; }
  .pct-threshold { font-size: 12px; font-weight: 600; margin-top: 3px; color: #f87171; }
  /* Límite de descarga: la última línea de la esfera es un chip tocable (diseño
     01-toque-en-la-esfera). El ::before agranda el área táctil a >= 44 px. */
  .limit-chip {
    position: relative; display: inline-flex; gap: 6px; align-items: center;
    margin-top: 5px; padding: 4px 10px; border-radius: 999px;
    background: rgba(0,0,0,.32); border: 1px solid rgba(254,202,202,.5);
    color: #fecaca; font: inherit; font-size: 11px; font-weight: 700; cursor: pointer;
    font-variant-numeric: tabular-nums;
    transition: transform 160ms var(--ease-out), border-color 160ms var(--ease-out);
  }
  .limit-chip::before { content: ""; position: absolute; inset: -14px -18px; }
  .limit-chip:hover { border-color: #eab308; }
  .limit-chip:active { transform: scale(.97); }
  .limit-chip[hidden] { display: none; }
  .limit-chip:focus-visible, .lim-dialog button:focus-visible, .lim-dialog input:focus-visible { outline: 2px solid #fff; outline-offset: 2px; }
  .lim-modal {
    position: fixed; inset: 0; z-index: 50; display: flex; align-items: center; justify-content: center;
    padding: 16px; background: rgba(3,6,9,.62); opacity: 0; visibility: hidden;
    transition: opacity 200ms var(--ease-out), visibility 200ms;
  }
  .lim-modal.open { opacity: 1; visibility: visible; }
  .lim-dialog {
    width: 340px; max-width: 100%; max-height: 100%; overflow-y: auto;
    background: #121921; border: 1px solid #303a47; border-radius: 16px; padding: 16px;
    box-shadow: 0 18px 50px rgba(0,0,0,.55); transform: scale(.96);
    transition: transform 200ms var(--ease-out);
  }
  .lim-modal.open .lim-dialog { transform: scale(1); }
  .lim-dialog button { font: inherit; color: inherit; cursor: pointer; }
  .lim-dialog h2 { font-size: 16px; margin: 0 0 4px; }
  .lim-dialog .lim-sub { margin: 0 0 14px; font-size: 12px; line-height: 1.45; color: #9aa6b3; }
  .lim-grid { display: grid; grid-template-columns: repeat(12, 1fr); gap: 8px; margin: 12px 0 6px; }
  .lim-grid button { grid-column: span 4; min-height: 60px; border-radius: 14px; background: #0b1117; border: 1px solid #303a47; display: flex; align-items: center; justify-content: center; padding: 6px; transition: border-color 160ms var(--ease-out), background 160ms var(--ease-out); }
  .lim-grid button:nth-child(-n+4) { grid-column: span 3; }
  .lim-grid button:hover { border-color: #eab308; }
  .lim-grid button:disabled { opacity: .5; cursor: not-allowed; }
  .lim-grid button[aria-pressed=true] { background: #2a2410; border-color: #eab308; color: #f5d98b; }
  .lim-grid b { font-size: 24px; font-variant-numeric: tabular-nums; }
  .lim-grid b small { font-size: 12px; color: #9aa6b3; margin-left: 1px; }
  .lim-impact { margin: 14px 0 10px; background: #0e141b; border: 1px solid #232c36; border-radius: 11px; padding: 9px 11px; }
  .lim-impact .k { display: block; font-size: 10px; color: #8593a3; letter-spacing: .3px; margin-bottom: 2px; }
  .lim-impact b { font-size: 15px; font-variant-numeric: tabular-nums; }
  .lim-token { margin: 0 0 10px; }
  .lim-token[hidden] { display: none; }
  .lim-token label { display: block; font-size: 11px; color: #9aa6b3; margin-bottom: 6px; }
  .lim-token .lim-token-row { display: flex; gap: 8px; }
  .lim-token input { flex: 1; min-width: 0; min-height: 44px; border-radius: 12px; background: #0b1117; border: 1px solid #303a47; color: #f5f7fa; padding: 0 12px; font: inherit; font-size: 14px; }
  .lim-token button { min-height: 44px; padding: 0 14px; border-radius: 12px; font-weight: 800; font-size: 14px; border: 1px solid #303a47; background: #18202a; }
  .lim-status { min-height: 34px; margin: 0 0 10px; font-size: 12px; line-height: 1.4; color: #9aa6b3; }
  .lim-status.warn { color: #f5d98b; }
  .lim-status.ok { color: #4ade80; }
  .lim-status.err { color: #f87171; }
  .lim-actions { display: flex; gap: 10px; }
  .lim-actions button { flex: 1; min-height: 46px; border-radius: 12px; font-weight: 800; font-size: 14px; border: 1px solid #303a47; background: #18202a; transition: transform 160ms var(--ease-out), opacity 160ms; }
  .lim-actions .primary { flex: 1.6; background: #eab308; border-color: #eab308; color: #1a1405; }
  .lim-actions button:active { transform: scale(.97); }
  .lim-actions button:disabled { opacity: .4; cursor: not-allowed; }
  @media (prefers-reduced-motion: reduce) {
    .lim-modal, .lim-dialog, .limit-chip, .lim-grid button, .lim-actions button { transition: none !important; }
  }
  .eta-box {
    margin-top: 4px; padding: 14px 22px; border-radius: 16px; background: #141b22;
    text-align: center; max-width: 340px; width: 100%;
    opacity: 0; transform: scale(0.97); visibility: hidden;
    transition: opacity 200ms var(--ease-out), transform 200ms var(--ease-out), visibility 200ms;
  }
  .eta-box.visible { opacity: 1; transform: scale(1); visibility: visible; }
  .eta-box .eta-goal {
    font-size: 13px; font-weight: 700; font-variant-numeric: tabular-nums;
  }
  .eta-goal.eta-ok { color: #4ade80; }
  .eta-goal.eta-warn { color: #f87171; }
  .lateral-pct { font-size: 12px; font-weight: 700; color: #e5e7eb; margin-top: 3px; font-variant-numeric: tabular-nums; }
  .lateral-remain { font-size: 10px; font-weight: 600; margin-top: 1px; font-variant-numeric: tabular-nums; }
  .usb-svg { flex-shrink: 0; color: #9aa4af; }
  .tower-svg { flex-shrink: 0; color: #9aa4af; }
  .updated { margin-top: 14px; font-size: 12px; color: #7b8794; }
  .live-dot {
    display: inline-block; width: 6px; height: 6px; border-radius: 50%;
    background: #6b7684; margin-right: 6px; vertical-align: middle;
    transition: background-color 300ms var(--ease-out);
  }
  .live-dot.ok { background: #4ade80; }
  .live-dot.stale { background: #ef4444; animation: pulse 1s ease-in-out infinite; }
  #mqtt-stale-text { color: #f87171; }
  @keyframes pulse { 50% { opacity: 0.3; } }
</style>
</head>
<body>
  <div class="io-row">
    <div class="io-col in"><div class="io-label" id="in-label"><svg class="io-svg" viewBox="0 0 24 24" width="14" height="14"><path d="M12 3v10m0 0l-4-4m4 4l4-4M4 19h16" stroke="currentColor" stroke-width="2" fill="none" stroke-linecap="round" stroke-linejoin="round"/></svg> Entrada</div><div class="io-value" id="in-w">-- W</div></div>
    <div class="io-center">
      <div class="verb" id="source-verb">Cargando…</div>
      <div class="emoji" id="source-emoji"></div>
    </div>
    <div class="io-col out"><div class="io-label" id="out-label">Salida <svg class="io-svg" viewBox="0 0 24 24" width="14" height="14"><path d="M12 21V11m0 0l-4 4m4-4l4 4M4 5h16" stroke="currentColor" stroke-width="2" fill="none" stroke-linecap="round" stroke-linejoin="round"/></svg></div><div class="io-value" id="out-w">-- W</div></div>
  </div>

  <!-- GEOMETRY SPEC (top, mirrored, manifold/elbow style): sdd/power-flow-bottom-nodes/design §4 —
       viewBox 0 0 300 130, hub (150,122) at the ring's top edge, nodes
       x=50/250 y=8 (bottom-center of each top node). AC and Solar are the
       two OUTER positions of the original 3-slot layout (x=50/150/250) —
       the middle slot (x=150, "Extra") was removed per
       sdd/power-flow-bottom-nodes+load-charge-priority consolidation
       (Extra/top + Batería/bottom merged into one lateral node next to the
       ring, see the GEOMETRY SPEC comment on .lateral-overlay below). AC/Solar
       paths are UNCHANGED — deleting the middle node doesn't require
       touching their geometry. Each side node drops straight down to a
       shared horizontal bus at y=65 (rounded 10px corners), then a single
       shared vertical trunk continues from the bus center (150,65) down to
       the hub. KEEP IN SYNC WITH App.tsx top connector Svg (and vice-versa). -->
  <div class="flow-top-wrap">
    <div class="icons-row top">
      <div class="icon-item">
        <div class="icon-circle" id="ac-circle"><svg class="tower-svg" viewBox="0 0 24 24" width="24" height="24"><defs><linearGradient id="towerGradAc" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#c2d0d8"/><stop offset="1" stop-color="#7c8f9c"/></linearGradient><linearGradient id="wingGradAc" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#4a6072"/><stop offset="1" stop-color="#1e2a35"/></linearGradient><linearGradient id="insulatorGradAc" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#9df0fb"/><stop offset="1" stop-color="#1fa8c2"/></linearGradient></defs><rect x="3.5" y="21" width="17" height="1.8" rx="0.9" fill="#12161b"/><rect x="3.5" y="21" width="17" height="0.6" rx="0.3" fill="#333b43" opacity="0.7"/><path d="M12,1.6 L7.2,21 M12,1.6 L16.8,21" stroke="url(#towerGradAc)" stroke-width="1.7" fill="none" stroke-linecap="round" stroke-linejoin="round"/><path d="M9.3,8.6 L14.7,8.6 M9.3,8.6 L14.7,14 M14.7,8.6 L9.3,14 M8.3,14 L15.7,14 M8.3,14 L11.6,21 M15.7,14 L12.4,21" stroke="url(#towerGradAc)" stroke-width="1.1" fill="none" stroke-linecap="round" stroke-linejoin="round"/><path d="M9.6,7.6 Q7.5,7.8 5,9.3 Q7.6,8.3 9.8,8.5 Z" fill="url(#wingGradAc)"/><path d="M14.4,7.6 Q16.5,7.8 19,9.3 Q16.4,8.3 14.2,8.5 Z" fill="url(#wingGradAc)"/><path d="M9,12.6 Q6.3,12.9 4,14.7 Q6.9,13.4 9.2,13.6 Z" fill="url(#wingGradAc)"/><path d="M15,12.6 Q17.7,12.9 20,14.7 Q17.1,13.4 14.8,13.6 Z" fill="url(#wingGradAc)"/><path d="M5,9.3 L5,10.3 M19,9.3 L19,10.3 M4,14.7 L4,15.7 M20,14.7 L20,15.7" stroke="#9aa8b0" stroke-width="1" stroke-linecap="round"/><ellipse cx="5" cy="11" rx="1.5" ry="1" fill="url(#insulatorGradAc)"/><ellipse cx="19" cy="11" rx="1.5" ry="1" fill="url(#insulatorGradAc)"/><ellipse cx="4" cy="16.4" rx="1.5" ry="1" fill="url(#insulatorGradAc)"/><ellipse cx="20" cy="16.4" rx="1.5" ry="1" fill="url(#insulatorGradAc)"/></svg></div>
        <div class="icon-watts" id="ac-w">0 W</div>
        <div class="icon-dir" id="ac-status"></div>
        <div class="icon-note" id="ac-note"></div>
        <div class="icon-name">AC</div>
      </div>
      <div class="icon-item">
        <div class="icon-circle" id="pv-circle">☀️</div>
        <div class="icon-watts" id="pv-w">0 W</div>
        <div class="icon-name">Solar</div>
      </div>
    </div>
    <svg class="flow-connectors top" viewBox="0 0 300 130" preserveAspectRatio="none" width="300" height="130">
      <path d="M 75,8 L 75,55 Q 75,65 85,65 L 140,65 Q 150,65 150,75 L 150,122" fill="none" stroke="#232c36" stroke-width="2"/>
      <path d="M 225,8 L 225,55 Q 225,65 215,65 L 160,65 Q 150,65 150,75 L 150,122" fill="none" stroke="#232c36" stroke-width="2"/>
      <path id="flow-ac-top" class="flow-overlay" d="M 75,8 L 75,55 Q 75,65 85,65 L 140,65 Q 150,65 150,75 L 150,122"/>
      <path id="flow-solar-top" class="flow-overlay" d="M 225,8 L 225,55 Q 225,65 215,65 L 160,65 Q 150,65 150,75 L 150,122"/>
    </svg>
  </div>

  <!-- GEOMETRY SPEC (ring + lateral battery hook) — REWRITTEN this batch
       per explicit user rejection of the previous "ring-row" composite
       (ring + battery centered together as one flex unit). That composite
       made the ring look off-center relative to the AC/Solar and CA/USB
       rows above/below it, since those rows center independently while
       the ring+battery composite had a different effective center due to
       the extra width living only on the battery's side.

       FIX: the ring (.ring-wrap) is centered ON ITS OWN again, directly as
       a body flex-column child (align-items:center — same mechanism the
       old pre-composite design used, and equivalent in spirit to the
       margin:auto centering AC/Solar and CA/USB rows use). The battery
       node is now a small decorative overlay: a short stub pokes out of
       the ring's right edge, bends 90° via a rounded Q-corner (same
       elbow visual grammar as flow-ac-top/flow-solar-top/flow-ac-out/
       flow-usb-out), then drops straight down, with the battery icon
       hanging below the bend — positioned via .lateral-overlay
       (position:absolute, anchored to .ring-wrap which has
       position:relative) so it consumes ZERO horizontal layout space and
       cannot affect the ring's own centering; it just visually overflows
       outward, like a badge/annotation over a chart.

       Concrete geometry (ring restored to 240px this batch — was 190px
       under the old composite design, see .ring-wrap comment above in
       <style>): anchor point = ring's right edge, vertical midpoint
       (left:240px, top:120px, relative to .ring-wrap). Hook path (local
       coords from that anchor): stub 10px right -> "M 0,0 L 10,0", Q
       quarter-corner (radius 4) bending down -> "Q 14,0 14,4", vertical
       drop 50px -> "L 14,54". flow-lateral-discharge's `d` is the exact
       reverse point sequence so charge/discharge read in opposite visual
       directions (existing per-direction-path convention, see DIRECTION
       note above .flow-bottom-wrap). The battery icon-item (.lateral-icon,
       56px wide) sits left:-26px top:54px relative to the same anchor —
       i.e. mostly centered under the drop line, biased slightly left so
       its RIGHT edge (the only edge that matters for clipping, since it's
       the side facing the viewport edge) stays as close to the ring as
       possible. Vertically the icon ends around local y=120(anchor)+54+
       ~69(icon height)=~243, i.e. just below the ring's own 240px bottom
       edge, landing in the gap area before .flow-bottom-wrap's CA/USB row
       starts (which reserves 122px of top padding for its own connector
       SVG) — no vertical overlap.

       Fit-check arithmetic (content width = viewport width - 32px body
       padding, ring 240px centered via body flex, hook+icon rightmost
       extends 30px beyond the ring's own right edge: 14(hook offset to
       drop line) + 16(icon's right portion beyond the drop line, since
       icon left:-26/width:56 -> right edge is 30px past the anchor) —
       re-verify: icon right edge relative to anchor = -26+56 = 30, hook
       offset itself (14) is INSIDE that span, so the binding rightmost
       extent is exactly 30px past the ring's right edge):
         320px viewport -> 288px content -> ring left offset (288-240)/2 =
           24px -> ring abs right edge = 16(body pad)+24+240 = 280px ->
           hook+icon rightmost = 280+30 = 310px -> 320-310 = 10px spare
         360px viewport -> 328px content -> ring left offset 44px ->
           ring abs right edge = 16+44+240 = 300px -> rightmost = 330px ->
           360-330 = 30px spare
         375px viewport -> 343px content -> ring left offset 51.5px ->
           ring abs right edge = 16+51.5+240 = 307.5px -> rightmost =
           337.5px -> 375-337.5 = 37.5px spare
       All positive, including the narrowest realistic 320px target (10px
       spare) — no clipping. This is tighter than the old composite's
       margin (21px spare at 320px with a 190px ring) because the ring is
       now back to full 240px size, but it still fits safely.
       KEEP IN SYNC WITH App.tsx lateral connector Svg (and vice-versa).

       LEFT MIRROR (Delta 2's own charge/discharge, sdd/power-flow-bottom-
       nodes): a second hook, exact x-mirror of the one above, exits the
       ring's LEFT edge at the same vertical midpoint (anchor left:0px
       instead of left:240px). Hook path uses negative local x (same
       viewBox, overflow:visible renders it fine, no clipping) — every x
       coordinate of the right hook's `d` is negated: "M 0,0 L 54,0 Q 62,0
       62,8" -> "M 0,0 L -54,0 Q -62,0 -62,8". Icon offset mirrors too:
       right side spans left:34px..90px (34+56 width) past the ring edge,
       so left side spans left:-90px..-34px (same 56px width, same 34px
       near-gap, same 90px total reach), i.e. CSS left:-90px.
       Fit-check for BOTH hooks coexisting at a ~430px real device (16px
       body padding each side, 32px total -> 398px content width): the
       ring is centered independently via body's flex (align-items:center)
       and the hook containers are width:0/height:0 absolute overlays that
       do NOT consume layout width, so left/right hooks do not compete for
       shared budget — each is checked independently against its own
       viewport edge:
         content width = 430 - 32 = 398px
         ring offset (centering margin each side) = (398-240)/2 = 79px
         ring abs left edge = 16(body pad) + 79 = 95px
         ring abs right edge = 16 + 79 + 240 = 335px
         right hook reach = 90px -> rightmost = 335+90 = 425px -> spare =
           430-425 = 5px (matches the existing right-side hook, tuned to
           exactly this margin per commit 154cf41)
         left hook reach = 90px (mirrored, identical) -> leftmost =
           95-90 = 5px -> spare = 5-0 = 5px
       Both sides get the SAME 5px spare, by symmetry of centered layout —
       no scaling-down needed, the naive "left+ring+right <= content"
       framing would wrongly assume the hooks consume layout width (they
       don't; only the ring does). KEEP IN SYNC WITH App.tsx. -->
  <div class="ring-wrap">
    <div class="ring" id="ring">
      <div class="ring-inner">
        <div class="pct" id="pct">--%</div>
        <div class="pct-sub">Tiempo restante<div class="dur" id="dur">--</div><div class="pct-eta" id="pct-eta"></div><button type="button" class="limit-chip" id="pct-threshold" aria-haspopup="dialog" aria-expanded="false" aria-controls="lim-modal" aria-label="Cambiar límite de descarga" hidden></button></div>
      </div>
    </div>
    <div class="lateral-overlay-left">
      <svg class="flow-connectors lateral" width="64" height="40" viewBox="0 0 64 40">
        <path d="M 0,0 L -54,0 Q -62,0 -62,8 L -62,38" fill="none" stroke="#232c36" stroke-width="2"/>
        <path id="flow-delta2-charge" class="flow-overlay" d="M 0,0 L -54,0 Q -62,0 -62,8 L -62,38"/>
        <path id="flow-delta2-discharge" class="flow-overlay" d="M -62,38 L -62,8 Q -62,0 -54,0 L 0,0"/>
      </svg>
      <div class="icon-item lateral-icon">
        <div class="icon-circle" id="delta2-circle">🔋</div>
        <div class="icon-watts" id="delta2-w">0 W</div>
        <div class="icon-name">Delta 2</div>
        <div class="lateral-pct" id="delta2-pct"></div>
        <div class="lateral-remain" id="delta2-remain-text"></div>
      </div>
    </div>
    <div class="lateral-overlay">
      <svg class="flow-connectors lateral" width="64" height="40" viewBox="0 0 64 40">
        <path d="M 0,0 L 54,0 Q 62,0 62,8 L 62,38" fill="none" stroke="#232c36" stroke-width="2"/>
        <path id="flow-lateral-charge" class="flow-overlay" d="M 0,0 L 54,0 Q 62,0 62,8 L 62,38"/>
        <path id="flow-lateral-discharge" class="flow-overlay" d="M 62,38 L 62,8 Q 62,0 54,0 L 0,0"/>
      </svg>
      <div class="icon-item lateral-icon">
        <div class="icon-circle" id="lateral-circle">🔋</div>
        <div class="icon-watts" id="lateral-w">0 W</div>
        <div class="icon-name">Batería</div>
        <div class="lateral-pct" id="lateral-pct"></div>
        <div class="lateral-remain" id="lateral-remain-text"></div>
      </div>
    </div>
  </div>

  <!-- GEOMETRY SPEC (manifold/elbow style): sdd/power-flow-bottom-nodes/design §4 —
       viewBox 0 0 300 130, hub (150,8), nodes x=50/150/250 y=122. Each side
       node connects to a shared horizontal bus at y=65 (rounded 10px
       corners), then a single shared vertical trunk continues from the
       bus center (150,65) to the hub. Center node is a straight vertical
       line (already aligned with hub x).
       DIRECTION: top-row paths (Entrada/input, see svg above) are defined
       node -> hub (source feeds the ring). Bottom-row paths below are
       defined hub -> node (the ring feeds the device) — opposite winding
       direction of the top row, same visual geometry, so the flow-dash
       animation reads correctly for each direction. Do not "normalize"
       bottom-row d start/end to match top row without re-checking this.
       CA and USB are the two OUTER positions of the original 3-slot layout
       (x=50/150/250) — the middle slot (x=150, "Batería") was removed, see
       the .lateral-overlay GEOMETRY SPEC above (Extra/top + Batería/bottom
       consolidated into one lateral node next to the ring). CA/USB paths
       are UNCHANGED. KEEP IN SYNC WITH App.tsx connector Svg (and
       vice-versa). -->
  <div class="flow-bottom-wrap">
    <svg class="flow-connectors" viewBox="0 0 300 130" preserveAspectRatio="none" width="300" height="130">
      <path d="M 150,8 L 150,55 Q 150,65 140,65 L 85,65 Q 75,65 75,75 L 75,122" fill="none" stroke="#232c36" stroke-width="2"/>
      <path d="M 150,8 L 150,55 Q 150,65 160,65 L 215,65 Q 225,65 225,75 L 225,122" fill="none" stroke="#232c36" stroke-width="2"/>
      <path id="flow-ac-out" class="flow-overlay" d="M 150,8 L 150,55 Q 150,65 140,65 L 85,65 Q 75,65 75,75 L 75,122"/>
      <path id="flow-usb-out" class="flow-overlay" d="M 150,8 L 150,55 Q 150,65 160,65 L 215,65 Q 225,65 225,75 L 225,122"/>
    </svg>
    <div class="icons-row bottom">
      <div class="icon-item">
        <div class="icon-circle"><svg class="tower-svg" viewBox="0 0 24 24" width="24" height="24"><defs><linearGradient id="towerGradCa" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#c2d0d8"/><stop offset="1" stop-color="#7c8f9c"/></linearGradient><linearGradient id="wingGradCa" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#4a6072"/><stop offset="1" stop-color="#1e2a35"/></linearGradient><linearGradient id="insulatorGradCa" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#9df0fb"/><stop offset="1" stop-color="#1fa8c2"/></linearGradient></defs><rect x="3.5" y="21" width="17" height="1.8" rx="0.9" fill="#12161b"/><rect x="3.5" y="21" width="17" height="0.6" rx="0.3" fill="#333b43" opacity="0.7"/><path d="M12,1.6 L7.2,21 M12,1.6 L16.8,21" stroke="url(#towerGradCa)" stroke-width="1.7" fill="none" stroke-linecap="round" stroke-linejoin="round"/><path d="M9.3,8.6 L14.7,8.6 M9.3,8.6 L14.7,14 M14.7,8.6 L9.3,14 M8.3,14 L15.7,14 M8.3,14 L11.6,21 M15.7,14 L12.4,21" stroke="url(#towerGradCa)" stroke-width="1.1" fill="none" stroke-linecap="round" stroke-linejoin="round"/><path d="M9.6,7.6 Q7.5,7.8 5,9.3 Q7.6,8.3 9.8,8.5 Z" fill="url(#wingGradCa)"/><path d="M14.4,7.6 Q16.5,7.8 19,9.3 Q16.4,8.3 14.2,8.5 Z" fill="url(#wingGradCa)"/><path d="M9,12.6 Q6.3,12.9 4,14.7 Q6.9,13.4 9.2,13.6 Z" fill="url(#wingGradCa)"/><path d="M15,12.6 Q17.7,12.9 20,14.7 Q17.1,13.4 14.8,13.6 Z" fill="url(#wingGradCa)"/><path d="M5,9.3 L5,10.3 M19,9.3 L19,10.3 M4,14.7 L4,15.7 M20,14.7 L20,15.7" stroke="#9aa8b0" stroke-width="1" stroke-linecap="round"/><ellipse cx="5" cy="11" rx="1.5" ry="1" fill="url(#insulatorGradCa)"/><ellipse cx="19" cy="11" rx="1.5" ry="1" fill="url(#insulatorGradCa)"/><ellipse cx="4" cy="16.4" rx="1.5" ry="1" fill="url(#insulatorGradCa)"/><ellipse cx="20" cy="16.4" rx="1.5" ry="1" fill="url(#insulatorGradCa)"/></svg></div>
        <div class="icon-watts" id="ac-out-w">0 W</div>
        <div class="icon-name">CA</div>
      </div>
      <div class="icon-item">
        <div class="icon-circle" id="usb-circle"><svg class="usb-svg" viewBox="0 0 24 12" width="18" height="9"><rect x="1" y="1" width="22" height="10" rx="5" fill="none" stroke="currentColor" stroke-width="2"/></svg></div>
        <div class="icon-watts" id="usb-out-w">0 W</div>
        <div class="icon-name">USB</div>
      </div>
    </div>
  </div>

  <div class="updated">
    <span class="live-dot" id="live-dot"></span>
    <span id="updated-text"></span>
    <span id="mqtt-stale-text"></span>
  </div>

  <div class="eta-box" id="eta-box">
    <div class="eta-goal" id="eta-goal"></div>
  </div>

  <div class="lim-modal" id="lim-modal" aria-hidden="true">
    <div class="lim-dialog" id="lim-dialog" role="dialog" aria-modal="true" aria-labelledby="lim-title" tabindex="-1">
      <h2 id="lim-title">Límite de descarga</h2>
      <p class="lim-sub">El equipo deja de entregar energía al llegar a este nivel. Con 0 % no hay límite.</p>
      <div class="lim-grid" id="lim-grid" role="group" aria-label="Atajos de reserva">
        <button type="button" data-set="0" aria-pressed="false"><b>0<small>%</small></b></button>
        <button type="button" data-set="5" aria-pressed="false"><b>5<small>%</small></b></button>
        <button type="button" data-set="10" aria-pressed="false"><b>10<small>%</small></b></button>
        <button type="button" data-set="15" aria-pressed="false"><b>15<small>%</small></b></button>
        <button type="button" data-set="20" aria-pressed="false"><b>20<small>%</small></b></button>
        <button type="button" data-set="25" aria-pressed="false"><b>25<small>%</small></b></button>
        <button type="button" data-set="30" aria-pressed="false"><b>30<small>%</small></b></button>
      </div>
      <div class="lim-impact"><span class="k" id="lim-impact-k"></span><b id="lim-impact-v"></b></div>
      <div class="lim-token" id="lim-token-box" hidden>
        <label for="lim-token">Código de control</label>
        <div class="lim-token-row">
          <input type="password" id="lim-token" autocomplete="off" autocapitalize="off" spellcheck="false">
          <button type="button" id="lim-token-save">Guardar</button>
        </div>
      </div>
      <p class="lim-status" id="lim-status" role="status" aria-live="polite"></p>
      <div class="lim-actions">
        <button type="button" id="lim-cancel">Cancelar</button>
        <button type="button" class="primary" id="lim-apply">Aplicar</button>
      </div>
    </div>
  </div>

  <script>
    // Umbrales de color del ring principal (rojo/amarillo/verde). Mismos
    // valores que RING_RED_MAX_PCT/RING_YELLOW_MAX_PCT en App.tsx (Expo) —
    // si cambian acá, cambiarlos ahí también para que no queden desincronizados.
    const RING_RED_MAX_PCT = 10;
    const RING_YELLOW_MAX_PCT = 20;

    // Ícono de batería en SVG (verde=carga, roja=descarga, gris=estable/sin datos).
    // Un solo shape, coloreado con currentColor según la clase, en vez de 3
    // archivos separados — mismo resultado visual, menos código repetido.
    const BATTERY_SVG = `<svg viewBox="0 0 28 16" width="26" height="15" style="display:block">
      <rect x="1" y="1" width="23" height="14" rx="3" fill="none" stroke="currentColor" stroke-width="2"/>
      <rect x="25" y="5.5" width="2.5" height="5" rx="1" fill="currentColor"/>
      <rect x="3.5" y="3.5" width="18" height="9" rx="1.5" fill="currentColor"/>
    </svg>`;
    function batteryIcon(state) {
      // state: 'charging' | 'discharging' | 'neutral'
      const cls = state === 'charging' ? 'batt-green' : state === 'discharging' ? 'batt-red' : 'batt-gray';
      return `<span class="batt-icon ${cls}">${BATTERY_SVG}</span>`;
    }

    // % y tiempo de carga/descarga DE ESTA batería puntual (no el combinado
    // del aro), pegados al nodo lateral — antes vivían en la sección
    // aparte #batteries, movidos acá a pedido del usuario. remain ya viene
    // calculado por el backend contemplando ambas direcciones.
    function setLateralStats(prefix, pct, remain) {
      document.getElementById(`${prefix}-pct`).textContent = pct != null ? pct.toFixed(1) + '%' : '';
      const remainEl = document.getElementById(`${prefix}-remain-text`);
      if (remain) {
        remainEl.textContent = remain.text;
        remainEl.style.color = remain.charging ? '#4ade80' : '#f87171';
      } else {
        remainEl.textContent = '';
      }
    }

    // ---- Límite de descarga (chip en la esfera + modal) ----
    // El valor mostrado es SIEMPRE el que reporta el equipo (min_dsg_soc de
    // /api/status); la UI nunca lo cambia por su cuenta salvo que el servidor
    // confirme (confirmed:true). El código de control vive solo en localStorage
    // y nunca se pinta ni se loguea.
    const LIM_VALUES = [0, 5, 10, 15, 20, 25, 30];
    const LIM_TOKEN_KEY = 'ecoflow_control_token';
    const LIM_TIMEOUT_MS = 15000;
    const lim = { state: 'closed', sel: null, applied: null, basis: null, rate: null,
              short: null, needToken: false, notice: '', unconf: false, detail: '', closeTimer: null };
    const limEl = (id) => document.getElementById(id);
    const pad2 = (n) => String(n).padStart(2, '0');
    function limStoredToken() { try { return localStorage.getItem(LIM_TOKEN_KEY) || ''; } catch (e) { return ''; } }
    function limClearToken() { try { localStorage.removeItem(LIM_TOKEN_KEY); } catch (e) { /* sin storage */ } }
    // Hora (reloj del navegador) a la que se llega a N con el consumo actual.
    function limEta(n) {
      if (lim.rate == null || lim.basis == null || !(lim.rate > 0) || lim.basis <= n) return '—';
      const t = new Date(Date.now() + ((lim.basis - n) / lim.rate) * 3600000);
      return pad2(t.getHours()) + ':' + pad2(t.getMinutes());
    }
    function limStatusMsg() {
      const s = lim.sel, a = lim.applied;
      if (lim.state === 'sending') return ['', 'Enviando al equipo…'];
      if (lim.state === 'done') return ['ok', '✓ Listo. El equipo ahora usa ' + a + ' %.'];
      if (lim.state === 'error') return ['err', 'No se pudo cambiar. El equipo sigue en ' + a + ' %.' + (lim.detail ? ' ' + lim.detail : '')];
      if (lim.needToken) return [lim.notice ? 'err' : 'warn', lim.notice || 'Escribe el código de control para cambiar el límite.'];
      if (lim.unconf && s !== a) return ['warn', 'Enviado, aún sin confirmar. Se actualizará cuando el equipo responda.'];
      if (s == null) return ['', 'Elige un límite.'];
      if (s === 0) return ['warn', 'Sin límite: la batería puede vaciarse por completo y acortar su vida útil.'];
      if (s >= 25) return ['warn', 'Un límite alto reduce mucho la energía que puedes usar.'];
      if (s === a) return ['', 'Es el límite que tiene el equipo ahora.'];
      return ['', 'Cambiará de ' + a + ' % a ' + s + ' %.'];
    }
    function limRender() {
      const chip = limEl('pct-threshold');
      if (lim.applied == null) {
        chip.hidden = true;
      } else {
        chip.hidden = false;
        chip.textContent = lim.short || ('Límite ' + lim.applied + '%');
      }
      const open = lim.state !== 'closed';
      chip.setAttribute('aria-expanded', open ? 'true' : 'false');
      limEl('lim-modal').classList.toggle('open', open);
      limEl('lim-modal').setAttribute('aria-hidden', open ? 'false' : 'true');
      const s = lim.sel;
      limEl('lim-impact-k').textContent = s == null ? 'Elige un límite' : 'Con el consumo actual llegas al ' + s + ' %';
      const eta = s == null ? '—' : limEta(s);
      limEl('lim-impact-v').textContent = eta === '—' ? '—' : 'a las ' + eta;
      const [cls, msg] = limStatusMsg();
      const st = limEl('lim-status');
      st.textContent = msg;
      st.className = 'lim-status ' + cls;
      const busy = lim.state === 'sending' || lim.state === 'done';
      limEl('lim-apply').textContent = lim.state === 'error' ? 'Reintentar' : s === 0 ? 'Quitar límite' : s == null ? 'Aplicar' : 'Aplicar ' + s + ' %';
      limEl('lim-apply').disabled = busy || s == null || lim.needToken || (s === lim.applied && lim.state !== 'error');
      limEl('lim-cancel').disabled = lim.state === 'sending';
      limEl('lim-token-box').hidden = !lim.needToken;
      document.querySelectorAll('#lim-grid [data-set]').forEach((b) => {
        b.setAttribute('aria-pressed', Number(b.dataset.set) === s ? 'true' : 'false');
        b.disabled = busy;
      });
    }
    function limOpen() {
      if (lim.applied == null || lim.state !== 'closed') return;
      lim.sel = LIM_VALUES.includes(lim.applied) ? lim.applied : null;
      lim.state = 'open'; lim.unconf = false; lim.needToken = false; lim.notice = ''; lim.detail = '';
      limRender();
      const pre = document.querySelector('#lim-grid [aria-pressed=true]') || document.querySelector('#lim-grid [data-set]');
      pre.focus();
    }
    function limClose() {
      clearTimeout(lim.closeTimer);
      lim.state = 'closed'; lim.needToken = false; lim.notice = '';
      limRender();
      limEl('pct-threshold').focus();
    }
    function limSelect(v) {
      if (lim.state === 'sending' || lim.state === 'done') return;
      lim.sel = v; lim.unconf = false; lim.detail = '';
      if (lim.state === 'error') lim.state = 'open';
      limRender();
    }
    function limFinishDone() {
      lim.state = 'done'; lim.unconf = false; limRender();
      clearTimeout(lim.closeTimer);
      lim.closeTimer = setTimeout(() => { if (lim.state === 'done') limClose(); }, 1600);
    }
    async function limApply() {
      if (lim.sel == null || lim.state === 'sending' || lim.state === 'done') return;
      const token = limStoredToken();
      if (!token) {
        lim.needToken = true; lim.notice = ''; limRender();
        limEl('lim-token').focus();
        return;
      }
      const n = lim.sel;
      lim.needToken = false; lim.notice = ''; lim.detail = ''; lim.unconf = false;
      lim.state = 'sending'; limRender();
      limEl('lim-dialog').focus();
      const ctrl = new AbortController();
      const to = setTimeout(() => ctrl.abort(), LIM_TIMEOUT_MS);
      try {
        const res = await fetch('/api/discharge-limit', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json', 'X-Control-Token': token },
          body: JSON.stringify({ limit: n }),
          signal: ctrl.signal,
        });
        let body = {};
        try { body = await res.json(); } catch (e) { body = {}; }
        if (res.ok) {
          if (body.confirmed === true) {
            lim.applied = n; // el equipo confirmó este valor
            limFinishDone();
            refresh();
          } else {
            lim.state = 'open'; lim.unconf = true; limRender();
          }
        } else if (res.status === 401) {
          limClearToken();
          lim.state = 'open'; lim.needToken = true; lim.notice = 'Código incorrecto'; limRender();
          limEl('lim-token').focus();
        } else if (res.status === 503) {
          lim.state = 'error'; lim.detail = body.error || 'El control no está configurado en el servidor.'; limRender();
        } else {
          lim.state = 'error'; lim.detail = body.error || ('Error ' + res.status + '.'); limRender();
        }
      } catch (e) {
        lim.state = 'error';
        lim.detail = e && e.name === 'AbortError' ? 'El servidor no respondió a tiempo.' : 'Sin conexión con el servidor.';
        limRender();
      } finally {
        clearTimeout(to);
      }
    }
    function limSaveToken() {
      const input = limEl('lim-token');
      const v = input.value.trim();
      if (!v) { input.focus(); return; }
      try { localStorage.setItem(LIM_TOKEN_KEY, v); } catch (e) { /* sin storage: no se puede guardar */ }
      input.value = '';
      lim.needToken = false; lim.notice = '';
      limApply();
    }
    // Cada sondeo de /api/status: actualiza el chip y el valor "actual del
    // equipo", pero NO toca la selección del usuario mientras el modal está abierto.
    function limOnStatus(d) {
      lim.applied = typeof d.min_dsg_soc === 'number' ? d.min_dsg_soc : null;
      lim.basis = typeof d.limit_basis_soc === 'number' ? d.limit_basis_soc : null;
      lim.rate = typeof d.discharge_pct_per_h === 'number' ? d.discharge_pct_per_h : null;
      lim.short = d.threshold_short || null;
      if (lim.state === 'open' && lim.unconf && lim.applied === lim.sel) { limFinishDone(); return; }
      limRender();
    }
    limEl('pct-threshold').addEventListener('click', limOpen);
    limEl('lim-apply').addEventListener('click', limApply);
    limEl('lim-cancel').addEventListener('click', () => { if (lim.state !== 'sending') limClose(); });
    limEl('lim-token-save').addEventListener('click', limSaveToken);
    limEl('lim-token').addEventListener('keydown', (e) => { if (e.key === 'Enter') limSaveToken(); });
    limEl('lim-grid').addEventListener('click', (e) => {
      const b = e.target.closest('[data-set]');
      if (b) limSelect(Number(b.dataset.set));
    });
    limEl('lim-modal').addEventListener('click', (e) => {
      if (e.target === limEl('lim-modal') && lim.state !== 'sending') limClose();
    });
    document.addEventListener('keydown', (e) => {
      if (lim.state === 'closed') return;
      if (e.key === 'Escape') { if (lim.state !== 'sending') limClose(); return; }
      if (e.key === 'Tab') { // el foco no se escapa del modal
        const f = Array.from(limEl('lim-dialog').querySelectorAll('button, input')).filter((x) => !x.disabled && !x.closest('[hidden]'));
        if (!f.length) return;
        const first = f[0], last = f[f.length - 1];
        if (e.shiftKey && (document.activeElement === first || !limEl('lim-dialog').contains(document.activeElement))) { e.preventDefault(); last.focus(); }
        else if (!e.shiftKey && document.activeElement === last) { e.preventDefault(); first.focus(); }
      }
    });

    let reqId = 0;
    async function refresh() {
      const myId = ++reqId;
      try {
        const res = await fetch('/api/status');
        const d = await res.json();
        if (myId !== reqId) return; // llegó una respuesta vieja después de una más nueva, se descarta
        if (!d.ready) {
          document.getElementById('source-verb').textContent = d.error || 'No listo todavía';
          document.getElementById('live-dot').classList.remove('ok');
          document.getElementById('live-dot').classList.add('stale');
          return;
        }
        document.getElementById('source-verb').textContent = d.source_verb;
        const sourceEmojiEl = document.getElementById('source-emoji');
        if (d.source_emoji === '🔌') {
          sourceEmojiEl.innerHTML = '<svg class="tower-svg" viewBox="0 0 24 24" width="24" height="24"><defs><linearGradient id="towerGradSrc" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#c2d0d8"/><stop offset="1" stop-color="#7c8f9c"/></linearGradient><linearGradient id="wingGradSrc" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#4a6072"/><stop offset="1" stop-color="#1e2a35"/></linearGradient><linearGradient id="insulatorGradSrc" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#9df0fb"/><stop offset="1" stop-color="#1fa8c2"/></linearGradient></defs><rect x="3.5" y="21" width="17" height="1.8" rx="0.9" fill="#12161b"/><rect x="3.5" y="21" width="17" height="0.6" rx="0.3" fill="#333b43" opacity="0.7"/><path d="M12,1.6 L7.2,21 M12,1.6 L16.8,21" stroke="url(#towerGradSrc)" stroke-width="1.7" fill="none" stroke-linecap="round" stroke-linejoin="round"/><path d="M9.3,8.6 L14.7,8.6 M9.3,8.6 L14.7,14 M14.7,8.6 L9.3,14 M8.3,14 L15.7,14 M8.3,14 L11.6,21 M15.7,14 L12.4,21" stroke="url(#towerGradSrc)" stroke-width="1.1" fill="none" stroke-linecap="round" stroke-linejoin="round"/><path d="M9.6,7.6 Q7.5,7.8 5,9.3 Q7.6,8.3 9.8,8.5 Z" fill="url(#wingGradSrc)"/><path d="M14.4,7.6 Q16.5,7.8 19,9.3 Q16.4,8.3 14.2,8.5 Z" fill="url(#wingGradSrc)"/><path d="M9,12.6 Q6.3,12.9 4,14.7 Q6.9,13.4 9.2,13.6 Z" fill="url(#wingGradSrc)"/><path d="M15,12.6 Q17.7,12.9 20,14.7 Q17.1,13.4 14.8,13.6 Z" fill="url(#wingGradSrc)"/><path d="M5,9.3 L5,10.3 M19,9.3 L19,10.3 M4,14.7 L4,15.7 M20,14.7 L20,15.7" stroke="#9aa8b0" stroke-width="1" stroke-linecap="round"/><ellipse cx="5" cy="11" rx="1.5" ry="1" fill="url(#insulatorGradSrc)"/><ellipse cx="19" cy="11" rx="1.5" ry="1" fill="url(#insulatorGradSrc)"/><ellipse cx="4" cy="16.4" rx="1.5" ry="1" fill="url(#insulatorGradSrc)"/><ellipse cx="20" cy="16.4" rx="1.5" ry="1" fill="url(#insulatorGradSrc)"/></svg>';
        } else {
          sourceEmojiEl.textContent = d.source_emoji;
        }

        const pct = d.percent != null ? d.percent : 0;
        const ring = document.getElementById('ring');
        ring.style.setProperty('--pct', pct);
        ring.style.setProperty('--ring-color', pct <= RING_RED_MAX_PCT ? '#ef4444' : pct <= RING_YELLOW_MAX_PCT ? '#eab308' : '#22c55e');
        document.getElementById('pct').textContent = (d.percent != null ? d.percent.toFixed(1) : '--') + '%';
        document.getElementById('dur').textContent = d.remain_duration || '--';

        // "Llena a las" y la alerta de batería baja se muestran pegadas al
        // tiempo restante del aro (antes vivían en la eta-box de la
        // derecha) — mismo dato, nuevo lugar, mismo estilo entre las dos.
        const pctEta = document.getElementById('pct-eta');
        pctEta.textContent = d.eta_text || '';
        pctEta.className = 'pct-eta ' + (d.eta_ok ? 'eta-ok' : 'eta-warn');
        limOnStatus(d);

        document.getElementById('ac-note').textContent = d.last_ac_short || 'sin registro';

        // La eta-box ahora solo aloja la Meta — "Llena a las", la alerta de
        // batería baja y "última vez que llegó AC" son informativas y ya
        // se muestran en el diagrama principal (aro y nodo AC).
        const etaBox = document.getElementById('eta-box');
        const etaGoal = document.getElementById('eta-goal');
        if (d.goal_label) {
          const icon = d.goal_met ? '✅' : '⚠️';
          etaGoal.textContent = `${icon} Meta: ${d.goal_floor}% para ${d.goal_label} (proyectás ${d.goal_projected.toFixed(0)}%)`;
          etaGoal.className = 'eta-goal ' + (d.goal_met ? 'eta-ok' : 'eta-warn');
          etaBox.classList.add('visible');
        } else {
          etaGoal.textContent = '';
          etaBox.classList.remove('visible');
        }

        document.getElementById('in-w').textContent = (d.in_w ?? '--') + ' W';
        document.getElementById('out-w').textContent = (d.out_w ?? '--') + ' W';
        document.getElementById('ac-w').textContent = (d.ac_w ?? '--') + ' W';
        const acCircle = document.getElementById('ac-circle');
        const acStatus = document.getElementById('ac-status');
        acCircle.className = 'icon-circle' + (d.has_ac ? ' charging' : '');
        acStatus.textContent = d.has_ac ? 'Sí' : 'No';
        acStatus.className = 'icon-dir' + (d.has_ac ? ' charging' : '');
        document.getElementById('pv-w').textContent = (d.pv_w ?? '--') + ' W';
        document.getElementById('pv-circle').className = 'icon-circle' + (d.pv_w > 0 ? ' charging' : '');
        document.getElementById('in-label').classList.toggle('active', d.in_w > 0);
        document.getElementById('out-label').classList.toggle('active', d.out_w > 0);

        // Fila inferior (bottom row): CA / USB, misma fuente de datos que
        // /api/status, nunca null (siempre 0 como mínimo). extra_in_w se
        // usa para el nodo lateral consolidado (ver más abajo), no tiene
        // ícono propio en esta fila.
        const acOutW = d.ac_out_w || 0;
        const extraInW = d.extra_in_w || 0;
        const usbOutW = d.usb_out_w || 0;
        document.getElementById('ac-out-w').textContent = acOutW + ' W';
        document.getElementById('usb-out-w').textContent = usbOutW + ' W';

        // Nodo lateral consolidado (fusión de los antiguos "Extra"/arriba y
        // "Batería"/abajo en uno solo, al lado del ring): solo extra_in_w O
        // extra_out_w es distinto de cero a la vez (nunca ambos a la vez,
        // confirmado en producción), así que el nodo muestra el que esté
        // activo. Descarga (extra_out_w > piso de ruido) = ícono rojo,
        // conector rojo, animación batería->ring. Carga (extra_in_w > piso
        // de ruido) = ícono verde, conector verde, animación ring->batería.
        // Ninguno activo = gris neutro, línea estática sin animar.
        const lateralCircle = document.getElementById('lateral-circle');
        const lateralOutW = d.extra_out_w || 0;
        const lateralInW = extraInW;
        const lateralDischarging = lateralOutW > 0;
        const lateralCharging = !lateralDischarging && lateralInW > 0;
        const lateralW = lateralDischarging ? lateralOutW : lateralInW;
        const lateralState = lateralDischarging ? 'discharging' : lateralCharging ? 'charging' : 'neutral';
        document.getElementById('lateral-w').textContent = lateralW + ' W';
        lateralCircle.innerHTML = batteryIcon(lateralState);
        lateralCircle.className = 'icon-circle' + (lateralState !== 'neutral' ? ' ' + lateralState : '');
        document.getElementById('flow-lateral-charge').classList.toggle('active', lateralCharging);
        document.getElementById('flow-lateral-discharge').classList.toggle('active', lateralDischarging);
        setLateralStats('lateral', d.soc_extra, d.extra_remain);

        // Nodo lateral izquierdo (espejo del de arriba, pero para la carga/
        // descarga PROPIA de la Delta 2, no la batería extra): misma lógica,
        // fuente de datos delta2_charge_w/delta2_discharge_w (derivados de
        // delta2_net_w, que ya es confiable — ver _gather_metrics). Nunca
        // ambos a la vez por construcción (uno de los dos siempre es 0).
        const delta2Circle = document.getElementById('delta2-circle');
        const delta2OutW = d.delta2_discharge_w || 0;
        const delta2InW = d.delta2_charge_w || 0;
        const delta2Discharging = delta2OutW > 0;
        const delta2Charging = !delta2Discharging && delta2InW > 0;
        const delta2W = delta2Discharging ? delta2OutW : delta2InW;
        const delta2State = delta2Discharging ? 'discharging' : delta2Charging ? 'charging' : 'neutral';
        document.getElementById('delta2-w').textContent = delta2W + ' W';
        delta2Circle.innerHTML = batteryIcon(delta2State);
        delta2Circle.className = 'icon-circle' + (delta2State !== 'neutral' ? ' ' + delta2State : '');
        document.getElementById('flow-delta2-charge').classList.toggle('active', delta2Charging);
        document.getElementById('flow-delta2-discharge').classList.toggle('active', delta2Discharging);
        setLateralStats('delta2', d.soc_delta2, d.delta2_remain);

        // Overlay de flujo animado (líneas conectoras): solo se anima la
        // línea del nodo cuyo wattage actual es mayor a 0.
        const acTopActive = (d.ac_w || 0) > 0;
        const solarActive = (d.pv_w || 0) > 0;
        const acOutActive = acOutW > 0;
        const usbActive = usbOutW > 0;
        document.getElementById('flow-ac-top').classList.toggle('active', acTopActive);
        document.getElementById('flow-solar-top').classList.toggle('active', solarActive);
        document.getElementById('flow-ac-out').classList.toggle('active', acOutActive);
        document.getElementById('flow-usb-out').classList.toggle('active', usbActive);


        // El fetch HTTP respondió, pero eso solo dice que el servidor está
        // vivo — no que la telemetría MQTT de la Delta 2 sea fresca. d.stale
        // viene calculado en el backend con el mismo criterio del watchdog
        // (updated_at vs WATCHDOG_STALE_MINUTES), así que un MQTT caído hace
        // horas se ve en rojo aunque el HTTP siga respondiendo.
        const liveDot = document.getElementById('live-dot');
        const staleText = document.getElementById('mqtt-stale-text');
        if (d.stale) {
          liveDot.classList.remove('ok');
          liveDot.classList.add('stale');
          staleText.textContent = d.stale_minutes != null
            ? ` · sin datos de la Delta 2 hace ${Math.round(d.stale_minutes)} min`
            : ' · sin datos de la Delta 2';
        } else {
          liveDot.classList.remove('stale');
          liveDot.classList.add('ok');
          staleText.textContent = '';
        }
        lastSuccessAt = Date.now();
      } catch (e) {
        document.getElementById('live-dot').classList.add('stale');
      }
    }

    // Contador de "desactualizado hace Xm" que sigue corriendo aunque el
    // fetch falle (no depende de que el servidor responda para contar).
    let lastSuccessAt = null;
    function tickClock() {
      const updatedText = document.getElementById('updated-text');
      if (lastSuccessAt == null) {
        updatedText.textContent = 'Conectando…';
        return;
      }
      const secs = Math.round((Date.now() - lastSuccessAt) / 1000);
      if (secs < 3) {
        updatedText.textContent = 'Actualizado ahora';
      } else if (secs < 60) {
        updatedText.textContent = `Actualizado hace ${secs}s`;
      } else {
        updatedText.textContent = `Desactualizado hace ${Math.round(secs / 60)}m`;
      }
    }

    refresh();
    setInterval(refresh, 2000);
    setInterval(tickClock, 1000);
  </script>
</body>
</html>
"""


def _parse_utc_offset(query: str):
    """tz_offset_min=<int> de la query string (minutos al este de UTC), o None."""
    value = parse_qs(query).get("tz_offset_min", [None])[0]
    try:
        return int(value) if value is not None else None
    except ValueError:
        return None


_discharge_limit_lock = threading.Lock()
_MAX_CONTROL_BODY_BYTES = 1024  # el cuerpo válido es {"limit": N}


class _DashboardHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass  # ya logueamos lo importante aparte; esto evita ruido por cada poll

    def _send(self, code: int, body: bytes, content_type: str) -> None:
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        # Sin esto, el navegador (o Telegram WebView) puede quedarse con un HTML
        # viejo mientras la API ya cambió de forma — como pasó una vez con
        # extra_in_w/extra_out_w renombrados a extra_net_w ("undefined W" en pantalla).
        self.send_header("Cache-Control", "no-store")
        # Sin esto, cualquier front separado (la app de Expo en Vercel, por
        # ejemplo) que llame a esta API desde otro dominio se queda bloqueada
        # por CORS del lado del navegador — la app nativa no lo sufre (no
        # aplica CORS), por eso pasaba desapercibido hasta que se desplegó la
        # versión web. No hay sesión ni cookies acá, así que "*" es seguro.
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(body)

    def do_OPTIONS(self):
        # Preflight de CORS para el POST de /api/ac-origin (lleva Content-Type:
        # application/json, así que el navegador manda OPTIONS antes).
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, X-Control-Token")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_GET(self):
        # El botón del Mini App de Telegram le pega un ?v=<timestamp> a la URL
        # para evitar el caché del lado del cliente (ver set_dashboard_menu_button)
        # — hay que cortar la query string antes de comparar la ruta, si no
        # cualquier pedido con "?" cae siempre al 404 de abajo.
        path, _, query = self.path.partition("?")
        if path in ("/", "/index.html"):
            self._send(200, DASHBOARD_HTML.encode("utf-8"), "text/html; charset=utf-8")
        elif path == "/api/status":
            try:
                payload = json.dumps(get_dashboard_status(_parse_utc_offset(query))).encode("utf-8")
                self._send(200, payload, "application/json")
            except Exception as exc:
                payload = json.dumps({"ready": False, "error": str(exc)}).encode("utf-8")
                self._send(500, payload, "application/json")
        elif path == "/api/cargas":
            try:
                # passive=True (misma caché que /api/status) — sin esto, cada
                # pedido forzaba una consulta activa al EcoFlow (lenta, unos
                # segundos), que era el retraso que se veía en el dashboard/app
                # antes de que apareciera la sección del plan de batería.
                message = build_battery_plan_message(_gather_metrics(passive=True)) if ECOFLOW_READY else ""
                payload = json.dumps({"message": message}).encode("utf-8")
                self._send(200, payload, "application/json")
            except Exception as exc:
                payload = json.dumps({"message": "", "error": str(exc)}).encode("utf-8")
                self._send(500, payload, "application/json")
        else:
            self._send(404, b"not found", "text/plain")

    def _send_json(self, code: int, payload: dict) -> None:
        self._send(code, json.dumps(payload).encode("utf-8"), "application/json")

    def _handle_discharge_limit(self) -> None:
        """Cambia el límite de descarga del equipo. Sin CONTROL_TOKEN configurado el
        endpoint queda cerrado, y nunca se toca el equipo antes de validar todo."""
        if not shared_state.CONTROL_TOKEN:
            self._send_json(503, {"error": "Control deshabilitado: falta configurar CONTROL_TOKEN en el servidor"})
            return
        sent = self.headers.get("X-Control-Token", "")
        if not hmac.compare_digest(sent.encode("utf-8"), shared_state.CONTROL_TOKEN.encode("utf-8")):
            self._send_json(401, {"error": "Código de control incorrecto"})
            return
        try:
            length = int(self.headers.get("Content-Length", 0))
        except ValueError:
            length = -1
        if not 0 <= length <= _MAX_CONTROL_BODY_BYTES:
            self._send_json(400, {"error": "Cuerpo ausente o demasiado grande"})
            return
        try:
            body = json.loads(self.rfile.read(length) or b"{}")
        except Exception:  # JSON inválido, UTF-8 inválido, anidado excesivo, etc.
            self._send_json(400, {"error": "El cuerpo debe ser JSON"})
            return
        limit = body.get("limit") if isinstance(body, dict) else None
        if isinstance(limit, bool) or not isinstance(limit, int) or not 0 <= limit <= 30:
            self._send_json(400, {"error": "limit debe ser un entero entre 0 y 30"})
            return
        if not ECOFLOW_READY:
            self._send_json(503, {"error": "El equipo no está configurado"})
            return
        if not _discharge_limit_lock.acquire(blocking=False):
            self._send_json(409, {"error": "Ya hay un cambio de límite en curso"})
            return
        try:
            confirmed = mqtt_client.set_min_discharge_soc(SN_DELTA2, limit)
        except Exception as exc:
            log.exception("No se pudo cambiar el límite de descarga a %d", limit)
            self._send_json(502, {"error": str(exc)})
            return
        finally:
            _discharge_limit_lock.release()
        log.info("Límite de descarga cambiado a %d %% (confirmado por el equipo: %s)", limit, confirmed)
        self._send_json(200, {"limit": limit, "confirmed": bool(confirmed)})

    def do_POST(self):
        if self.path == "/api/discharge-limit":
            self._handle_discharge_limit()
        elif self.path == "/api/ac-origin":
            try:
                length = int(self.headers.get("Content-Length", 0))
                body = json.loads(self.rfile.read(length) or b"{}")
                origin = body.get("origin")
                if origin not in ("unclassified", "grid", "plant"):
                    self._send(400, b'{"error":"origin debe ser unclassified, grid o plant"}', "application/json")
                    return
                shared_state.AC_ORIGIN = origin
                # Choosing the plant means the street grid is out; anything
                # else clears that assumption.
                shared_state.GRID_OUT = origin == "plant"
                shared_state._save_persisted_state()
                payload = json.dumps({"ac_origin": shared_state.AC_ORIGIN, "grid_out": shared_state.GRID_OUT}).encode("utf-8")
                self._send(200, payload, "application/json")
            except Exception as exc:
                payload = json.dumps({"error": str(exc)}).encode("utf-8")
                self._send(500, payload, "application/json")
        else:
            self._send(404, b"not found", "text/plain")


def run_dashboard_server() -> None:
    weather.get_sky()  # primera consulta de clima en segundo plano, antes del primer pedido
    server = http.server.ThreadingHTTPServer(("0.0.0.0", PORT), _DashboardHandler)
    log.info("Dashboard web escuchando en el puerto %d", PORT)
    server.serve_forever()

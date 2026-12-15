# discharge-limit-control
Botón para fijar el límite de descarga de la batería (Delta 2) en la web y en la app Expo, escribiendo `minDsgSoc` en el equipo.
Diseño elegido: `design/discharge-limit-options/01-toque-en-la-esfera.html` (opción 1, «Toque en la esfera»). Rama: `feature/discharge-limit-control`.

## Specs
- S1: «vamos a disennar un boton en la app tanto web como en la de expo para poder setear el limite de descarga de la bateria». El disparador es la línea de la esfera «15% a las 05:10» convertida en chip tocable, sin botón nuevo y «quita el icono del lapiz» (sin icono de lápiz).
- S2: «tienes que poner los porcientos en 0 5 10 15 20 25 y 30». Siete tarjetas, solo número y «%»: «estos textos los puedes quitar de cada uno» (sin leyendas). Expo: hoja inferior; web: modal centrado.
- S3: una sola tarjeta de impacto, en dos líneas: «Con el consumo actual llegas al 15 %» / «a las 05:10» (sin la duración).
- S4: la hoja lleva el mensaje de estado, «Cancelar» y «Aplicar 15 %» («Quitar límite» si es 0, «Reintentar» si hubo error); estados: cerrado, abierto, enviando, confirmado, error, sin límite (0 %).
- S5: el valor mostrado solo cambia cuando el equipo confirma `minDsgSoc`; si no confirma a tiempo, se informa «enviado, aún sin confirmar» y el valor mostrado sigue siendo el del equipo. Hora del chip/tarjeta para un valor N: ahora + (`limit_basis_soc` − N) / `discharge_pct_per_h` horas (campos de `/api/status`); si el ritmo es `null` o `limit_basis_soc` ≤ N no hay hora y se muestra «—».
- S6: backend `POST /api/discharge-limit` con `{"limit": N}`: entero 0–30 (rango Delta 2 verificado en la integración de referencia), publica por MQTT `{"moduleType":2,"operateType":"dsgCfg","params":{"minDsgSoc":N}}`; protegido con `CONTROL_TOKEN` (cabecera `X-Control-Token`, sin variable = deshabilitado, falla cerrado). Respuestas: 200 `{limit, confirmed}` (puede tardar ~8 s); 400/401/409/502/503 con `{error}`. Los clientes piden el código una vez (401/503 → avisar, 401 → volver a pedirlo) y lo guardan en el dispositivo.
- S7: «si a la hora de entrar en modo silencio esta en 0 tienes que avisarme ... cada 5 min hasta que yo te diga que esta bien» — HECHO (commit 651be98).

## Tasks
- [x] T0 · S7 · inline · 651be98 aviso de reserva en 0 % + diseño elegido (f469544)
- [x] T1 · S5 S6 · inline · (commit en la rama: «feat(api): set the discharge limit») · backend: `mqtt_client.set_min_discharge_soc`, `POST /api/discharge-limit`, token, tests
- [x] T2 · S1-S5 · writer (este repo; terminado inline tras corte de cuota) · web: chip en la esfera + modal en `dashboard_server.py`
- [x] T3 · S1-S5 · writer (repo `ecoflow-monitor-app`; verificado inline tras atasco del worker: typecheck, 11 pruebas, capturas) · Expo: chip en la esfera + hoja inferior
- [ ] T4 · S1-S6 · inline · verificación cruzada, README, notas de despliegue (`CONTROL_TOKEN`, `railway up`)

## Log
- L1: «vamos a disennar un boton en la app tanto web como en la de expo para poder setear el limite de descarga de la bateria»
- L2: «me gusta la 1 es la mas minimalista pero tienes que poner los porcientos en 0 5 10 15 20 25 y 30»
- L3: «quita el icono del lapiz»
- L4: comentarios de diseño: «esto que dice exactamente ?» → «Con el consumo actual llegas al 15 % / a las 05:10»; «estos textos los puedes quitar de cada uno».
- L5: «y tienes que agregar una funcionalidad que si a la hora de entrar en modo silencio si esta en 0 tienes que avisarme de que esta en 0 y eso me lo vas a mandar cada 5 min hasta que yo te diga que esta bien que este al 0 la reserva»
- L6: «vale y puedes hacer la implementacion completa»
- Límite de slice: la rama ya superó ~400 líneas (T0 = 655); T1..T3 van en commits propios y la entrega se decide al publicar.
- Prueba real en producción (2026-12-15): 15 → 20 → 15 %, ambos `confirmed: true` y `/api/status` siguió al equipo; el comando `dsgCfg/minDsgSoc` queda verificado contra el equipo real. Hallazgo: el equipo no responde a `latestQuotas` con `minDsgSoc`, solo lo reporta periódicamente, por eso a veces `confirmed:false` (la UI espera el sondeo).

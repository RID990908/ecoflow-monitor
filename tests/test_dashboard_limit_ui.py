"""Pruebas estáticas de la UI del límite de descarga (chip en la esfera + modal).

El comportamiento en el navegador se verifica aparte (Chrome headless contra un
servidor stub); aquí se afirma sobre el HTML servido y que el JS sea válido.
"""
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault("TELEGRAM_BOT_TOKEN", "test")
os.environ.setdefault("TELEGRAM_CHAT_ID", "0")

import dashboard_server  # noqa: E402

HTML = dashboard_server.DASHBOARD_HTML


def _modal_html():
    start = HTML.index('id="lim-modal"')
    end = HTML.index("<script>", start)
    return HTML[start:end]


class LimitUiMarkupTests(unittest.TestCase):
    def test_seven_cards_0_to_30_step_5(self):
        values = re.findall(r'data-set="(\d+)"', _modal_html())
        self.assertEqual(values, ["0", "5", "10", "15", "20", "25", "30"])

    def test_cards_have_only_number_and_percent(self):
        cards = re.findall(r'<button[^>]*data-set="\d+"[^>]*>(.*?)</button>', _modal_html())
        self.assertEqual(len(cards), 7)
        for c in cards:
            self.assertRegex(c, r"^<b>\d+<small>%</small></b>$")

    def test_no_pencil_icon_and_no_legends(self):
        low = HTML.lower()
        for bad in ("✏", "✎", "🖉", "pencil", "lapiz", "lápiz"):
            self.assertNotIn(bad, low)
        for legend in ("sin reserva", "reserva alta", "recomendado"):
            self.assertNotIn(legend, low)

    def test_chip_is_a_button_replacing_threshold_line(self):
        self.assertRegex(HTML, r'<button[^>]*id="pct-threshold"')

    def test_dialog_accessibility(self):
        self.assertIn('role="dialog"', HTML)
        self.assertIn('aria-modal="true"', HTML)
        self.assertIn("prefers-reduced-motion", HTML)
        self.assertIn(":focus-visible", HTML)
        self.assertIn("'Escape'", HTML)

    def test_endpoint_header_and_storage(self):
        self.assertIn("/api/discharge-limit", HTML)
        self.assertIn("X-Control-Token", HTML)
        self.assertIn("ecoflow_control_token", HTML)
        self.assertIn("Código de control", HTML)
        self.assertIn("JSON.stringify({ limit: n })", HTML)

    def test_state_texts_from_design(self):
        for text in (
            "Enviando al equipo",
            "✓ Listo. El equipo ahora usa ",
            "No se pudo cambiar. El equipo sigue en ",
            "Enviado, aún sin confirmar. Se actualizará cuando el equipo responda.",
            "Código incorrecto",
            "Quitar límite",
            "Reintentar",
            "Con el consumo actual llegas al ",
        ):
            self.assertIn(text, HTML)

    def test_token_is_never_logged(self):
        self.assertNotRegex(HTML, r"console\.\w+\([^)]*[tT]oken")


@unittest.skipUnless(shutil.which("node"), "node no disponible")
class LimitUiScriptTests(unittest.TestCase):
    def test_inline_script_is_valid_javascript(self):
        scripts = re.findall(r"<script>(.*?)</script>", HTML, re.S)
        self.assertTrue(scripts)
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "page.js")
            with open(path, "w", encoding="utf-8") as fh:
                fh.write(scripts[-1])
            res = subprocess.run(["node", "--check", path], capture_output=True, text=True)
        self.assertEqual(res.returncode, 0, res.stderr)


if __name__ == "__main__":
    unittest.main()

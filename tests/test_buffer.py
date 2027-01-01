"""Pruebas del envio de eventos pendientes despues de un corte del backend."""

import asyncio
import os
import tempfile
import unittest
from unittest.mock import patch

from src.buffer.queue_manager import GestorColas
from src.buffer.sqlite_store import AlmacenSQLite
from src.commands.process_event import ComandoProcesarEvento
from src.core.contexto import ContextoEjecucion, EstadoAgente
from src.core.logger import LoggerEstructurado


def setUpModule():
    LoggerEstructurado.obtener_instancia().configurar(nivel="CRITICAL")


class Backend:
    """Recibe eventos en vivo y por lotes, como el backend real."""

    def __init__(self):
        self.disponible, self.recibidos, self.envios = True, [], 0

    async def transmitir(self, eventos, agente_id):
        await asyncio.sleep(0)
        if not self.disponible:
            return False
        self.envios += 1
        if self.envios > 200:
            raise AssertionError("reenvio sin fin")
        self.recibidos += [e["n"] if "n" in e else e["event_type"] for e in eventos]
        return True


class PruebasCorte(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.almacen = AlmacenSQLite(os.path.join(self.dir.name, "buffer.db"))
        await self.almacen.inicializar()
        self.backend = Backend()
        self.contexto = ContextoEjecucion.obtener_instancia()
        self.contexto.estado = EstadoAgente.ACTIVO
        parche = patch("src.buffer.queue_manager.ESPERA_REINTENTO", 0.05)
        parche.start()
        self.addCleanup(parche.stop)
        self.gestor = GestorColas(self.almacen, self.backend, tamano_maximo_cola=5)
        await self.gestor.iniciar()

    async def asyncTearDown(self):
        await self.gestor.detener()
        await self.almacen.cerrar()
        self.dir.cleanup()

    async def enviar(self, *numeros):
        for n in numeros:
            await self.gestor.encolar({"event_id": f"e{n}", "tipo": "evento_llamada", "n": n})
            await asyncio.sleep(0.01)

    async def test_lo_pendiente_llega_en_orden_aunque_sigan_entrando_eventos(self):
        await self.enviar(1)
        self.backend.disponible = False
        await self.enviar(2, 3)
        self.backend.disponible = True
        await self.enviar(*range(4, 20))
        await asyncio.sleep(0.2)
        self.assertEqual(self.backend.recibidos, list(range(1, 20)))

    async def test_lo_pendiente_llega_sin_eventos_nuevos(self):
        self.backend.disponible = False
        await self.enviar(1)
        self.backend.disponible = True
        await asyncio.sleep(0.3)
        self.assertEqual(self.backend.recibidos, [1])

    async def test_en_modo_seguro_no_envia(self):
        self.contexto.estado = EstadoAgente.MODO_SEGURO
        await self.enviar(1)
        await asyncio.sleep(0.2)
        self.assertEqual(self.backend.recibidos, [])
        self.contexto.estado = EstadoAgente.ACTIVO
        await asyncio.sleep(0.2)
        self.assertEqual(self.backend.recibidos, [1])

    async def test_eventos_de_sistema_se_envian_una_vez(self):
        self.backend.disponible = False
        for tipo in ("Reload", "DeviceStateChange"):
            await ComandoProcesarEvento({"tipo": tipo}, gestor_colas=self.gestor).ejecutar()
        await asyncio.sleep(0.05)
        self.assertEqual(await self.almacen.contar_pendientes(), 2)
        self.backend.disponible = True
        await asyncio.sleep(0.3)
        self.assertEqual(self.backend.recibidos, ["Reload", "DeviceStateChange"])

    async def test_evento_sin_id_de_una_version_anterior(self):
        await self.almacen.guardar({"tipo": "sistema", "event_type": "Reload"})
        await asyncio.sleep(0.3)
        await self.enviar(1)
        self.assertEqual(self.backend.recibidos, ["Reload", 1])

    async def test_cola_llena_conserva_el_orden(self):
        for n in range(12):
            await self.gestor.encolar({"event_id": f"e{n}", "tipo": "evento_llamada", "n": n})
        await asyncio.sleep(0.3)
        self.assertEqual(self.backend.recibidos, list(range(12)))


if __name__ == "__main__":
    unittest.main()

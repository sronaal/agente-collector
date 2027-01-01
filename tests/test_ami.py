"""Pruebas del cliente y el conector AMI contra un servidor AMI simulado.

Los mensajes son capturas de Asterisk 20.6.
"""

import asyncio
import hashlib
import unittest

from src.connectors.ami_client import ClienteAMI, ErrorAMI
from src.connectors.ami_connector import ConectorAMI
from src.core.logger import LoggerEstructurado
from src.strategies.normalization import NormalizadorAMI, NormalizadorQueue

CANAL = {"Uniqueid": "1.0", "Linkedid": "1.0", "Channel": "PJSIP/101-1", "CallerIDNum": "101",
         "Context": "int", "Exten": "200"}
DESTINO = {**CANAL, "Uniqueid": "1.1", "Channel": "PJSIP/200-2", "CallerIDNum": "200", "Exten": ""}


def setUpModule():
    LoggerEstructurado.obtener_instancia().configurar(nivel="CRITICAL")


class ServidorAMI:
    def __init__(self, secreto="clave", responde=True, codec="ulaw"):
        self.codec = codec
        self.secreto, self.responde, self.acciones = secreto, responde, []

    async def __aenter__(self):
        self.servidor = await asyncio.start_server(self._atender, "127.0.0.1", 0)
        self.puerto = self.servidor.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *_):
        self.escritor.close()
        self.servidor.close()

    def enviar(self, **cabeceras):
        self.escritor.write("".join(f"{k}: {v}\r\n" for k, v in cabeceras.items()).encode() + b"\r\n")

    def evento(self, nombre, base=None, **extra):
        self.enviar(Event=nombre, **{**(base or {}), **{k.replace("_", "-"): v for k, v in extra.items()}})

    async def _atender(self, lector, escritor):
        self.escritor = escritor
        escritor.write(b"Asterisk Call Manager/9.0.0\r\n")
        try:
            while True:
                crudo = (await lector.readuntil(b"\r\n\r\n")).decode().strip()
                accion = dict(linea.split(": ", 1) for linea in crudo.split("\r\n"))
                self.acciones.append(accion)
                nombre, ident = accion["Action"], accion.get("ActionID", "")
                if nombre == "Challenge":
                    self.enviar(Response="Success", ActionID=ident, Challenge="42")
                elif nombre == "Login":
                    bien = accion["Key"] == hashlib.md5(f"42{self.secreto}".encode()).hexdigest()
                    self.enviar(Response="Success" if bien else "Error", ActionID=ident, Message="x")
                elif self.responde:
                    self.enviar(Response="Success", ActionID=ident, Value=self.codec)
        except (asyncio.IncompleteReadError, ConnectionError):
            pass


class PruebasCliente(unittest.IsolatedAsyncioTestCase):
    async def test_clave_incorrecta(self):
        async with ServidorAMI() as s:
            with self.assertRaises(ErrorAMI):
                await ClienteAMI("127.0.0.1", s.puerto, "u", "otra").conectar()

    async def test_sin_servidor(self):
        with self.assertRaises(ErrorAMI):
            await ClienteAMI("127.0.0.1", 1, timeout=1).conectar()

    async def test_el_secreto_no_viaja_en_claro(self):
        async with ServidorAMI() as s:
            cliente = ClienteAMI("127.0.0.1", s.puerto, "u", "clave")
            await cliente.conectar()
            self.assertTrue((await cliente.enviar_accion({"Action": "Ping"})).es_exitoso)
            self.assertNotIn("clave", str(s.acciones))
            await cliente.cerrar()
            self.assertFalse(cliente.esta_conectado)

    async def test_rechaza_saltos_de_linea(self):
        async with ServidorAMI() as s:
            cliente = ClienteAMI("127.0.0.1", s.puerto, "u", "clave")
            await cliente.conectar()
            with self.assertRaises(ValueError):
                await cliente.enviar_accion({"Action": "Ping\r\nAction: Command"})
            await cliente.cerrar()

    async def test_avisa_si_asterisk_no_responde(self):
        avisos = []
        async with ServidorAMI(responde=False) as s:
            cliente = ClienteAMI("127.0.0.1", s.puerto, "u", "clave", timeout=0.2,
                                 al_desconectar=lambda: avisos.append(1))
            await cliente.conectar()
            with self.assertRaises(ErrorAMI):
                await cliente.enviar_accion({"Action": "Ping"})
            await asyncio.sleep(0.1)
            self.assertEqual(avisos, [1])
            self.assertFalse(cliente.esta_conectado)


class PruebasConector(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.s = await ServidorAMI().__aenter__()
        self.c = ConectorAMI("127.0.0.1", self.s.puerto, "u", "clave")
        await self.c.conectar()

    async def asyncTearDown(self):
        await self.c.desconectar()
        await self.s.__aexit__()

    async def recibidos(self):
        await asyncio.sleep(0.05)
        cola = self.c._cola_eventos
        return [cola.get_nowait() for _ in range(cola.qsize())]

    async def test_una_llamada_de_dos_canales_es_un_solo_registro(self):
        self.s.evento("Newchannel", CANAL)
        self.s.evento("Newchannel", DESTINO)
        self.s.evento("DialBegin", CANAL, DestChannel="PJSIP/200-2", DestUniqueid="1.1")
        self.s.evento("Newstate", DESTINO, ChannelStateDesc="Up")
        self.s.evento("Newstate", CANAL, ChannelStateDesc="Ring")
        self.s.evento("Newstate", CANAL, ChannelStateDesc="Up")
        await asyncio.sleep(0.05)
        self.s.evento("RTCPReceived", CANAL, From="10.0.0.1:4000", RTT="0.0200",
                      Report0FractionLost="64", Report0IAJitter="80")
        self.s.evento("Hangup", DESTINO, Cause="16")
        self.s.evento("Hangup", CANAL, Cause="16", Cause_txt="Normal Clearing")
        self.s.evento("Cdr", UniqueID="1.1", StartTime="2027-01-01 10:00:00")
        eventos = await self.recibidos()
        self.assertEqual([e["tipo"] for e in eventos],
                         ["NewChannel", "Dial", "Answer", "RTCPReceived", "Hangup"])
        rtcp = eventos[3]
        self.assertEqual((rtcp["fraccion_perdida"], rtcp["jitter"], rtcp["rtt"]),
                         ("25.00", "10.00", "20.00"))

        normalizador = NormalizadorAMI()
        final = [normalizador.normalizar(e) for e in eventos][-1][-1]
        self.assertEqual(final["tipo"], "llamada_completa")
        datos = final["datos"]
        self.assertEqual((datos["origen"], datos["destino"], datos["respondio"], datos["causa"]),
                         ("101", "200", True, "Normal Clearing"))

    async def jitter(self, codec):
        self.s.codec = codec
        self.s.evento("Newchannel", CANAL)
        self.s.evento("Newstate", CANAL, ChannelStateDesc="Up")
        await asyncio.sleep(0.05)
        self.s.evento("RTCPReceived", CANAL, Report0FractionLost="0", Report0IAJitter="480")
        return (await self.recibidos())[-1]["jitter"]

    async def test_jitter_con_opus(self):
        self.assertEqual(await self.jitter("(opus)"), "10.00")

    async def test_jitter_sin_codec_conocido_no_se_informa(self):
        self.assertEqual(await self.jitter("(ulaw|opus)"), "")

    async def test_transferencia_que_cambia_linkedid_registra_el_cuelgue(self):
        self.s.evento("Newchannel", CANAL)
        self.s.evento("Newchannel", DESTINO)
        self.s.evento("Hangup", {**DESTINO, "Linkedid": "1.1"})
        self.s.evento("Hangup", {**CANAL, "Linkedid": "0.5"})
        eventos = await self.recibidos()
        self.assertEqual([(e["tipo"], e["id_unico"]) for e in eventos],
                         [("NewChannel", "1.0"), ("Hangup", "1.0")])
        self.assertEqual(self.c._inicio_llamadas, {})

    async def test_cdr_con_zona_horaria(self):
        self.s.evento("Cdr", UniqueID="1.0", StartTime="2027-01-01 10:00:00", AnswerTime="",
                      BillableSeconds="7", Disposition="ANSWERED")
        (cdr,) = await self.recibidos()
        self.assertRegex(cdr["inicio"], r"^2027-01-01T10:00:00[+-]\d\d:\d\d$")
        self.assertEqual((cdr["respuesta"], cdr["duracion_facturable"]), ("", "7"))

    async def test_cola(self):
        self.s.evento("QueueParams", Queue="ventas", Calls="2", ServiceLevel="60", ServicelevelPerf="85.5")
        self.s.evento("QueueMember", Queue="ventas", Name="Ana", Location="PJSIP/100", Status="1")
        self.s.evento("QueueCallerJoin", CANAL, Queue="ventas", Position="1")
        parametros, miembro, entrada = await self.recibidos()
        self.assertEqual((parametros["llamadas_en_cola"], parametros["nivel_servicio"]), ("2", "85.5"))
        self.assertEqual((miembro["nombre"], miembro["interface"]), ("Ana", "PJSIP/100"))
        datos = NormalizadorQueue().normalizar(entrada)["datos"]
        self.assertEqual((datos["subtipo"], datos["cola"], datos["origen"]), ("QueueEntry", "ventas", "101"))

    async def test_perder_la_conexion_termina_la_lectura(self):
        self.s.escritor.close()
        with self.assertRaises(ConnectionError):
            async for _ in self.c.leer_eventos():
                pass
        self.assertFalse(self.c.esta_conectado)


if __name__ == "__main__":
    unittest.main()

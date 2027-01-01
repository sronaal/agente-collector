"""Cliente asincrono minimo para Asterisk Manager Interface (AMI).

Usa solo la libreria estandar. Cubre lo que el agente necesita:
iniciar sesion, enviar acciones, recibir eventos y detectar la
perdida de la conexion.
"""

from __future__ import annotations

import asyncio
import hashlib
import itertools
from typing import Awaitable, Callable, Dict, Optional

from src.core.logger import LoggerEstructurado


class ErrorAMI(ConnectionError):
    """La conexion o la sesion AMI no esta disponible."""


class Mensaje:
    """Mensaje AMI. Los nombres de cabecera no distinguen mayusculas."""

    def __init__(self, cabeceras: Dict[str, str]) -> None:
        self._cabeceras = {k.lower(): v for k, v in cabeceras.items()}

    def get(self, nombre: str, defecto: str = "") -> str:
        """Valor de la cabecera; el marcador ``<unknown>`` equivale a vacio."""
        valor = self._cabeceras.get(nombre.lower())
        return defecto if valor is None or valor == "<unknown>" else valor

    @property
    def es_exitoso(self) -> bool:
        return self.get("Response").lower() == "success"


ManejadorEvento = Callable[[Mensaje], Awaitable[None]]


class ClienteAMI:
    """Conexion AMI con una tarea de lectura en segundo plano.

    Args:
        host: Direccion del servidor Asterisk.
        puerto: Puerto TCP del AMI.
        usuario: Usuario definido en manager.conf.
        secreto: Secreto del usuario. No viaja en claro: se usa el reto MD5.
        timeout: Segundos maximos para conectar y para cada respuesta.
        al_desconectar: Se invoca si la conexion se pierde sin pedirlo.
    """

    def __init__(
        self,
        host: str,
        puerto: int = 5038,
        usuario: str = "",
        secreto: str = "",
        timeout: float = 5.0,
        al_desconectar: Optional[Callable[[], None]] = None,
    ) -> None:
        self.host = host
        self.puerto = puerto
        self.usuario = usuario
        self._secreto = secreto
        self.timeout = timeout
        self._al_desconectar = al_desconectar
        self._manejadores: Dict[str, ManejadorEvento] = {}
        self._pendientes: Dict[str, asyncio.Future[Mensaje]] = {}
        self._ids = itertools.count(1)
        self._lector: Optional[asyncio.StreamReader] = None
        self._escritor: Optional[asyncio.StreamWriter] = None
        self._tarea_lectura: Optional[asyncio.Task] = None
        self._conectado = False
        self.logger = LoggerEstructurado.obtener_instancia()

    @property
    def esta_conectado(self) -> bool:
        return self._conectado

    def al_evento(self, *nombres: str) -> Callable[[ManejadorEvento], ManejadorEvento]:
        """Decorador que registra un manejador para uno o varios eventos."""
        def registrar(manejador: ManejadorEvento) -> ManejadorEvento:
            for nombre in nombres:
                self._manejadores[nombre.lower()] = manejador
            return manejador
        return registrar

    async def conectar(self) -> None:
        """Abre el socket e inicia sesion.

        Raises:
            ErrorAMI: Si no hay conexion o Asterisk rechaza las credenciales.
        """
        try:
            self._lector, self._escritor = await asyncio.wait_for(
                asyncio.open_connection(self.host, self.puerto), self.timeout
            )
            # Saludo: "Asterisk Call Manager/x.y.z"
            saludo = await asyncio.wait_for(self._lector.readline(), self.timeout)
        except (OSError, asyncio.TimeoutError) as error:
            await self.cerrar()
            raise ErrorAMI(f"Sin conexion con {self.host}:{self.puerto}") from error
        if not saludo.startswith(b"Asterisk Call Manager"):
            await self.cerrar()
            raise ErrorAMI(f"{self.host}:{self.puerto} no es un servicio AMI")

        self._conectado = True
        self._tarea_lectura = asyncio.create_task(self._leer())
        try:
            reto = await self.enviar_accion({"Action": "Challenge", "AuthType": "MD5"})
            clave = hashlib.md5((reto.get("Challenge") + self._secreto).encode()).hexdigest()
            sesion = await self.enviar_accion({
                "Action": "Login", "AuthType": "MD5",
                "Username": self.usuario, "Key": clave, "Events": "on",
            })
        except ErrorAMI:
            await self.cerrar()
            raise
        if not sesion.es_exitoso:
            await self.cerrar()
            raise ErrorAMI(f"Asterisk rechazo la sesion: {sesion.get('Message')}")

    async def enviar_accion(self, accion: Dict[str, str]) -> Mensaje:
        """Envia una accion y espera su respuesta.

        Una accion sin respuesta indica un socket muerto: se cierra la
        conexion para que el agente reconecte.

        Raises:
            ErrorAMI: Si no hay conexion o no llega respuesta a tiempo.
        """
        if not self._conectado or self._escritor is None:
            raise ErrorAMI("AMI desconectado")
        lineas = [f"{k}: {v}" for k, v in accion.items()]
        if any("\r" in linea or "\n" in linea for linea in lineas):
            raise ValueError("Una accion AMI no puede contener saltos de linea")

        id_accion = f"callmetric-{next(self._ids)}"
        lineas.append(f"ActionID: {id_accion}")
        respuesta: asyncio.Future[Mensaje] = asyncio.get_running_loop().create_future()
        self._pendientes[id_accion] = respuesta
        try:
            self._escritor.write(("\r\n".join(lineas) + "\r\n\r\n").encode())
            await self._escritor.drain()
            return await asyncio.wait_for(respuesta, self.timeout)
        except asyncio.TimeoutError as error:
            self._escritor.close()
            raise ErrorAMI(f"Sin respuesta a {accion.get('Action')}") from error
        except OSError as error:
            raise ErrorAMI("Conexion AMI perdida") from error
        finally:
            self._pendientes.pop(id_accion, None)

    async def cerrar(self) -> None:
        """Cierra la sesion y el socket sin avisar a ``al_desconectar``."""
        self._al_desconectar = None
        if self._conectado and self._escritor is not None:
            try:
                self._escritor.write(b"Action: Logoff\r\n\r\n")
                await self._escritor.drain()
            except OSError:
                pass
        self._conectado = False
        if self._tarea_lectura is not None:
            self._tarea_lectura.cancel()
            await asyncio.gather(self._tarea_lectura, return_exceptions=True)
            self._tarea_lectura = None
        if self._escritor is not None:
            self._escritor.close()
            self._escritor = None

    async def _leer(self) -> None:
        """Lee mensajes hasta que se cierra el socket."""
        assert self._lector is not None
        cabeceras: Dict[str, str] = {}
        try:
            while linea := await self._lector.readline():
                texto = linea.decode("utf-8", errors="replace").rstrip("\r\n")
                if texto:
                    nombre, _, valor = texto.partition(":")
                    cabeceras[nombre] = valor.strip()
                elif cabeceras:
                    await self._despachar(Mensaje(cabeceras))
                    cabeceras = {}
        except (OSError, ValueError) as error:
            # ValueError: linea mayor que el limite del StreamReader
            self.logger.error("Error leyendo de AMI", contexto={"error": str(error)})
        finally:
            self._conectado = False
            for pendiente in self._pendientes.values():
                if not pendiente.done():
                    pendiente.set_exception(ErrorAMI("Conexion AMI perdida"))
            if self._al_desconectar is not None:
                self._al_desconectar()

    async def _despachar(self, mensaje: Mensaje) -> None:
        if mensaje.get("Response"):
            pendiente = self._pendientes.get(mensaje.get("ActionID"))
            if pendiente is not None and not pendiente.done():
                pendiente.set_result(mensaje)
            return
        evento = mensaje.get("Event")
        manejador = self._manejadores.get(evento.lower())
        if manejador is None:
            return
        try:
            await manejador(mensaje)
        except Exception as error:
            self.logger.error(
                "Error en manejador AMI", contexto={"evento": evento, "error": str(error)}
            )

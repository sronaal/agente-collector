"""Cliente WebSocket asincrono para eventos en tiempo real.

Mantiene una conexion persistente con el backend para
transmitir eventos de llamadas con latencia menor a 500ms.
Implementa reconexion automatica con backoff exponencial
y un bucle de fondo que mantiene la conexion viva.
"""

from __future__ import annotations

import asyncio
import json
import time
from enum import Enum
from typing import Any, Dict, Optional

import websockets
from websockets.protocol import State

from src.core.logger import LoggerEstructurado
from src.strategies.retry_policy import BackoffExponencial, EstrategiaReintento


class EstadoConexion(Enum):
    """Estados posibles de la conexión WebSocket."""
    DESCONECTADO = "desconectado"
    CONECTANDO = "conectando"
    CONECTADO = "conectado"
    RECONECTANDO = "reconectando"
    CERRANDO = "cerrando"
    ERROR = "error"


class CircuitBreakerWS:
    """Circuit breaker para conexiones WebSocket.
    
    States:
        CLOSED → Funciona normalmente
        OPEN → Fallos consecutivos, no intentar reconexión
        HALF_OPEN → Probando si el backend se recuperó
    """
    
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"
    
    def __init__(
        self,
        umbral_fallos: int = 5,
        timeout_recuperacion: float = 60.0,
    ):
        self.umbral_fallos = umbral_fallos
        self.timeout_recuperacion = timeout_recuperacion
        self.estado = self.CLOSED
        self.fallos_consecutivos = 0
        self.ultimo_fallo: float = 0.0
    
    def registrar_fallo(self) -> None:
        """Registra un fallo de conexión."""
        self.fallos_consecutivos += 1
        self.ultimo_fallo = time.time()
        
        if self.fallos_consecutivos >= self.umbral_fallos:
            self.estado = self.OPEN
    
    def registrar_exito(self) -> None:
        """Registra una conexión exitosa."""
        self.fallos_consecutivos = 0
        self.estado = self.CLOSED
    
    def puede_intentar(self) -> bool:
        """Verifica si se debe intentar una reconexión."""
        if self.estado == self.CLOSED:
            return True
        
        if self.estado == self.OPEN:
            if time.time() - self.ultimo_fallo >= self.timeout_recuperacion:
                self.estado = self.HALF_OPEN
                return True
            return False
        
        # HALF_OPEN: permitir un intento
        return True


class ClienteWebSocket:
    """Cliente WebSocket asincrono con reconexion automatica.

    Mantiene una conexion persistente al backend para
    transmision en tiempo real de eventos. Ejecuta un
    bucle de reconexion en background que asegura que
    la conexion siempre este activa.

    Args:
        url_destino: URL del endpoint WebSocket del backend.
        max_intentos_conexion: Maximo de intentos de reconexion.
        intervalo_ping: Intervalo de keepalive en segundos.
        intervalo_reconexion: Segundos entre reintentos de reconexion.
        estrategia_reintento: Estrategia de reintento.
    """

    def __init__(
        self,
        url_destino: str = "",
        max_intentos_conexion: int = 10,
        intervalo_ping: float = 30.0,
        intervalo_reconexion: float = 5.0,
        estrategia_reintento: Optional[EstrategiaReintento] = None,
    ) -> None:
        self.url = url_destino
        self.max_intentos = max_intentos_conexion
        self.intervalo_ping = intervalo_ping
        self.intervalo_reconexion = intervalo_reconexion
        self.estrategia = estrategia_reintento or BackoffExponencial()
        self._conexion: Optional[Any] = None
        self._conectado = False
        self._agente_id: str = ""
        self._activo = False
        self._tarea_reconexion: Optional[asyncio.Task] = None
        self.logger = LoggerEstructurado.obtener_instancia()
        self._circuit_breaker = CircuitBreakerWS(
            umbral_fallos=5,
            timeout_recuperacion=60.0,
        )
        self._estadoConexion: EstadoConexion = EstadoConexion.DESCONECTADO

    @property
    def esta_conectado(self) -> bool:
        return self._conectado

    @property
    def estadoConexion(self) -> EstadoConexion:
        """Retorna el estado actual de la conexión."""
        return self._estadoConexion

    async def conectar(self, agente_id: str) -> bool:
        """Establece conexion WebSocket con el backend.

        Inicia el bucle de reconexion en background.

        Args:
            agente_id: UUID del agente para autenticacion.

        Returns:
            True si la conexion fue exitosa.
        """
        self._agente_id = agente_id
        self._estadoConexion = EstadoConexion.CONECTANDO

        if not self.url:
            self.logger.advertencia("URL WebSocket no configurada")
            return False

        self._activo = True
        exito = await self._conectar_intentar()
        self._tarea_reconexion = asyncio.create_task(self._bucle_reconexion())
        return exito

    async def _conectar_intentar(self) -> bool:
        """Intenta establecer conexion con reintentos."""
        for intento in range(1, self.max_intentos + 1):
            try:
                cabeceras = {"X-Agent-ID": self._agente_id}
                self._conexion = await websockets.connect(
                    self.url,
                    additional_headers=cabeceras,
                    ping_interval=None,
                    close_timeout=5.0,
                )
                self._conectado = True
                self._estadoConexion = EstadoConexion.CONECTADO
                self.logger.info(
                    "Conexión WebSocket establecida",
                    contexto={"url": self.url}
                )
                return True

            except websockets.exceptions.InvalidStatus as error:
                if error.response.status_code in (401, 403):
                    await self._manejar_rechazo_autenticacion()
                    return False
                
                self.logger.advertencia(
                    f"Fallo conexión WebSocket ({intento}/{self.max_intentos})",
                    contexto={"error": str(error)}
                )
            except Exception as error:
                self.logger.advertencia(
                    f"Fallo conexión WebSocket ({intento}/{self.max_intentos})",
                    contexto={"error": str(error)}
                )
        
        if intento >= self.max_intentos:
            self._estadoConexion = EstadoConexion.ERROR
        
        self.logger.error("No se pudo establecer conexión WebSocket")
        return False

    async def _reconexion_rapida(self) -> bool:
        """Intento único de reconexión para el bucle de fondo.
        
        A diferencia de _conectar_intentar(), solo hace 1 intento
        para no bloquear el bucle de reconexión.
        """
        try:
            cabeceras = {"X-Agent-ID": self._agente_id}
            self._conexion = await websockets.connect(
                self.url,
                additional_headers=cabeceras,
                ping_interval=None,
                close_timeout=5.0,
            )
            self._conectado = True
            self._estadoConexion = EstadoConexion.CONECTADO
            from src.core.contexto import ContextoEjecucion
            ctx = ContextoEjecucion.obtener_instancia()
            ctx.metricas.ws_conexiones_exitosas += 1
            self.logger.info(
                "Reconexión WebSocket exitosa",
                contexto={"url": self.url}
            )
            return True
        except Exception as error:
            from src.core.contexto import ContextoEjecucion
            ctx = ContextoEjecucion.obtener_instancia()
            ctx.metricas.ws_conexiones_fallidas += 1
            self.logger.advertencia(
                "Intento de reconexión fallido",
                contexto={"error": str(error)}
            )
            return False

    async def _manejar_rechazo_autenticacion(self) -> None:
        """Maneja rechazo de autenticación en WebSocket.
        
        Activa modo seguro del agente cuando el handshake
        es rechazado por el backend.
        """
        from src.core.contexto import ContextoEjecucion
        contexto = ContextoEjecucion.obtener_instancia()
        contexto.activar_modo_seguro()
        
        self.logger.error(
            "Autenticación rechazada por backend WebSocket",
            contexto={
                "agente_id": self._agente_id,
                "accion": "modo_seguro_activado"
            }
        )

    async def _bucle_reconexion(self) -> None:
        """Bucle de fondo que mantiene la conexión activa.
        
        Usa intentos rápidos (1 por ciclo) con backoff exponencial
        entre ciclos para no bloquear el procesamiento.
        """
        intentos_fallidos = 0
        
        while self._activo:
            try:
                if not self._conectado or self._conexion is None:
                    # Verificar circuit breaker antes de intentar
                    if not self._circuit_breaker.puede_intentar():
                        self.logger.info(
                            "Circuit breaker OPEN, esperando recuperación..."
                        )
                        await asyncio.sleep(30.0)
                        continue
                    
                    self._estadoConexion = EstadoConexion.RECONECTANDO
                    exito = await self._reconexion_rapida()
                    if not exito:
                        self._circuit_breaker.registrar_fallo()
                        intentos_fallidos += 1
                        demora = min(
                            self.intervalo_reconexion * (2 ** min(intentos_fallidos, 5)),
                            300.0
                        )
                        await asyncio.sleep(demora)
                        continue
                    else:
                        self._circuit_breaker.registrar_exito()
                        intentos_fallidos = 0
                        from src.core.contexto import ContextoEjecucion
                        ctx = ContextoEjecucion.obtener_instancia()
                        ctx.metricas.ws_reconexiones += 1
                else:
                    if self._conexion.state is State.CLOSED:
                        self._conectado = False
                        self._estadoConexion = EstadoConexion.DESCONECTADO
                        self.logger.advertencia("WebSocket cerrado detectado")
                        continue
                
                await asyncio.sleep(self.intervalo_reconexion)
                
            except asyncio.CancelledError:
                break
            except Exception as error:
                self.logger.error(
                    "Error en bucle de reconexión WebSocket",
                    contexto={"error": str(error)}
                )
                await asyncio.sleep(self.intervalo_reconexion)

    async def cerrar(self, codigo: int = 1000, motivo: str = "") -> None:
        """Cierra la conexión WebSocket con un close code específico.
        
        Args:
            codigo: Close code WebSocket (1000=normal, 1008=policy, etc.)
            motivo: Razón del cierre.
        """
        self._activo = False
        self._estadoConexion = EstadoConexion.CERRANDO

        if self._tarea_reconexion is not None:
            self._tarea_reconexion.cancel()
            try:
                await self._tarea_reconexion
            except (asyncio.CancelledError, Exception):
                pass
            self._tarea_reconexion = None

        self._conectado = False
        if self._conexion is not None:
            try:
                await self._conexion.close(code=codigo, reason=motivo)
            except Exception:
                pass
            self._conexion = None
            self.logger.info(
                "Conexión WebSocket cerrada",
                contexto={"code": codigo, "reason": motivo}
            )
        self._estadoConexion = EstadoConexion.DESCONECTADO

    async def enviar_evento(
        self,
        evento: Dict[str, Any],
        agente_id: str,
    ) -> bool:
        """Envia un evento individual por WebSocket.

        Si no hay conexion activa, reintenta conectarse.

        Args:
            evento: Evento normalizado a enviar.
            agente_id: UUID del agente.

        Returns:
            True si el envio fue exitoso.
        """
        if not self._conectado or self._conexion is None:
            exito = await self._conectar_intentar()
            if not exito:
                return False

        try:
            mensaje = json.dumps(evento, ensure_ascii=False, default=str)
            await self._conexion.send(mensaje)
            from src.core.contexto import ContextoEjecucion
            ctx = ContextoEjecucion.obtener_instancia()
            ctx.metricas.ws_eventos_enviados += 1
            return True

        except websockets.exceptions.ConnectionClosed as error:
            self._conectado = False
            from src.core.contexto import ContextoEjecucion
            ctx = ContextoEjecucion.obtener_instancia()
            ctx.metricas.ws_eventos_fallidos += 1
            if hasattr(error, 'code') and error.code in (1008, 1003):
                await self._manejar_rechazo_autenticacion()
                return False
            self.logger.error(
                "Conexión WebSocket cerrada",
                contexto={"code": getattr(error, 'code', None), "error": str(error)}
            )
            self._estadoConexion = EstadoConexion.ERROR
            return False
        except Exception as error:
            self.logger.error(
                "Error enviando evento por WebSocket",
                contexto={"error": str(error)}
            )
            from src.core.contexto import ContextoEjecucion
            ctx = ContextoEjecucion.obtener_instancia()
            ctx.metricas.ws_eventos_fallidos += 1
            self._conectado = False
            self._estadoConexion = EstadoConexion.ERROR
            return False

    async def reconectar(self, agente_id: str, codigo: int = 1000) -> bool:
        """Reintenta la conexión WebSocket."""
        await self.cerrar(codigo=codigo, motivo="Reconexión solicitada")
        return await self.conectar(agente_id)

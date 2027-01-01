"""Conector AMI: traduce los eventos de Asterisk a los del agente.

Implementa la interfaz ConectorBase sobre ClienteAMI. Los nombres de
eventos y cabeceras corresponden a Asterisk 13 o superior.
"""

# Habilitar evaluacion diferida de type hints (Python 3.7+)
from __future__ import annotations

# Modulo para manejo de tareas asincronas y colas
import asyncio
# Conversion de las fechas del CDR
import datetime
# Modulo para jitter en backoff de reconexion
import random
# Reloj monotono para medir la duracion de las llamadas
import time
# Registro acotado de canales secundarios
from collections import OrderedDict
# Tipos para firmas de metodos con type hints
from typing import Any, AsyncIterator, Callable, Dict, Optional

# Cliente AMI propio (sin dependencias externas)
from src.connectors.ami_client import ClienteAMI, Mensaje

# Interfaz abstracta que esta clase implementa (patron Strategy)
from src.connectors.base import ConectorBase
# Logger estructurado singleton para registro de eventos
from src.core.logger import LoggerEstructurado

# Frecuencia del reloj RTP por codec (RFC 3551 y RFC 7587). G722 usa 8 kHz
# por una excepcion historica del estandar, aunque muestrea a 16 kHz.
RELOJ_RTP = {
    **dict.fromkeys(("ulaw", "alaw", "gsm", "g722", "g723", "g726", "g729", "ilbc", "speex"), 8000),
    "speex16": 16000,
    "siren7": 16000,
    "siren14": 32000,
    "speex32": 32000,
    "opus": 48000,
}


class ConectorAMI(ConectorBase):
    """Conector que captura eventos AMI de Asterisk.

    Usa ClienteAMI para gestionar la conexion AMI,
    registrar callbacks por tipo de evento y exponer los
    eventos como un stream asincrono iterable.

    Args:
        host: Direccion IP del servidor Asterisk.
        puerto: Puerto TCP del AMI.
        usuario: Usuario de autenticacion AMI.
        secreto: Contrasena de autenticacion AMI.
        timeout_accion: Timeout para acciones AMI en segundos.
        procesar_evento: Callback opcional para procesar cada evento recibido.
    """

    def __init__(
        self,
        host: str,
        puerto: int = 5038,
        usuario: str = "",
        secreto: str = "",
        timeout_accion: float = 5.0,
        procesar_evento: Optional[Callable[[Dict[str, Any]], None]] = None,
    ) -> None:
        # Direccion IP del servidor Asterisk
        self.host = host
        # Puerto TCP del AMI (5038 es el default de Asterisk)
        self.puerto = puerto
        # Nombre de usuario para autenticacion AMI
        self.usuario = usuario
        # Contrasena para autenticacion AMI (MD5 en el protocolo)
        self.secreto = secreto
        # Timeout maximo para esperar respuesta a acciones AMI
        self.timeout_accion = timeout_accion
        # Callback opcional para pipeline externo
        self.procesar_evento = procesar_evento
        # Cliente AMI (None hasta conectar)
        self.gestor_llamadas: Optional[ClienteAMI] = None
        # Cola asincrona que actua como buffer entre callbacks AMI y pipeline
        self._cola_eventos: asyncio.Queue[Dict[str, Any]] = asyncio.Queue(maxsize=5000)
        # Segundos entre consultas del estado de las colas
        self.intervalo_colas = 60.0
        # Bandera de estado de conexion
        self._conectado = False
        # Parametros de reconexion con backoff exponencial
        self._max_intentos_reconexion = 10
        self._demora_inicial_reconexion = 1.0
        self._demora_maxima_reconexion = 30.0
        # Logger singleton para registro de eventos
        self.logger = LoggerEstructurado.obtener_instancia()
        # Llamadas en curso: id_unico -> instante de inicio (reloj monotono)
        self._inicio_llamadas: Dict[str, float] = {}
        # Reloj RTP de cada llamada en curso, necesario para convertir el jitter
        self._reloj_llamadas: Dict[str, int] = {}
        self._tareas: set[asyncio.Task] = set()
        # Canales de destino ya vistos, para descartar tambien sus CDR
        self._canales_secundarios: OrderedDict[str, None] = OrderedDict()

    @property
    def esta_conectado(self) -> bool:
        """Indica si hay una conexion activa con Asterisk AMI."""
        return self._conectado

    async def conectar(self) -> None:
        """Establece la conexion con Asterisk AMI.

        Raises:
            ConnectionError: Si no se puede establecer la conexion.
        """
        # Registrar intento de conexion con datos del servidor
        self.logger.info(
            "Conectando a Asterisk AMI",
            contexto={"host": self.host, "puerto": self.puerto, "usuario": self.usuario}
        )

        self.gestor_llamadas = ClienteAMI(
            host=self.host,
            puerto=self.puerto,
            usuario=self.usuario,
            secreto=self.secreto,
            timeout=self.timeout_accion,
            al_desconectar=self._al_perder_conexion,
        )
        # Registrar antes de conectar para no perder los primeros eventos
        self._registrar_manejadores_eventos()

        try:
            await self.gestor_llamadas.conectar()
            self._conectado = True
            await self._solicitar_queue_status()
            tarea = asyncio.create_task(self._refrescar_colas())
            self._tareas.add(tarea)
            tarea.add_done_callback(self._tareas.discard)
            self.logger.info("Conexion AMI establecida exitosamente")
        except Exception as error:
            # Marcar como desconectado en caso de error
            self._conectado = False
            self.logger.error(
                "Error al conectar con Asterisk AMI",
                contexto={"error": str(error)}
            )
            # Relanzar como ConnectionError con mensaje descriptivo
            raise ConnectionError(f"No se pudo conectar a {self.host}:{self.puerto}") from error

    def _al_perder_conexion(self) -> None:
        """Hace que leer_eventos termine y el motor inicie la reconexion."""
        self._conectado = False
        self.logger.advertencia("Asterisk cerro la conexion AMI")

    async def conectar_con_reintentos(self) -> None:
        """Intenta conectar con backoff exponencial y jitter.

        Reintenta la conexion hasta _max_intentos_reconexion veces
        con demora exponencial creciente y jitter aleatorio.

        Raises:
            ConnectionError: Si se agotan todos los intentos.
        """
        intento = 0
        while intento < self._max_intentos_reconexion:
            try:
                await self.conectar()
                self.logger.info(
                    "Reconexion AMI exitosa",
                    contexto={"intentos_realizados": intento + 1}
                )
                return
            except ConnectionError as e:
                intento += 1
                if intento >= self._max_intentos_reconexion:
                    self.logger.error(
                        "Reconexion AMI agotada",
                        contexto={"max_intentos": self._max_intentos_reconexion}
                    )
                    raise
                demora = self._demora_inicial_reconexion * (2 ** (intento - 1))
                demora = min(demora, self._demora_maxima_reconexion)
                # Jitter ±25% para evitar tormenta de reconexiones
                demora *= 0.75 + (random.random() * 0.5)
                self.logger.advertencia(
                    "Reintentando conexion AMI",
                    contexto={
                        "intento": intento,
                        "max_intentos": self._max_intentos_reconexion,
                        "demora_seg": round(demora, 1),
                    }
                )
                await asyncio.sleep(demora)

    async def desconectar(self) -> None:
        """Cierra la conexion con Asterisk AMI de forma segura."""
        # Marcar como desconectado inmediatamente (previene nuevos envios)
        self._conectado = False

        for tarea in list(self._tareas):
            tarea.cancel()

        # Solo cerrar si hay un gestor de llamadas activo
        if self.gestor_llamadas is not None:
            try:
                await self.gestor_llamadas.cerrar()
                self.logger.info("Conexion AMI cerrada correctamente")
            except Exception as error:
                self.logger.error(
                    "Error al cerrar conexion AMI",
                    contexto={"error": str(error)}
                )
                raise

    async def _solicitar_queue_status(self) -> None:
        """Solicita el estado actual de las colas via AMI QueueStatus.

        Asterisk responde con eventos QueueParams (uno por cola),
        QueueEntry (llamadas esperando), QueueMember (agentes).
        Es necesario invocarlo explicitamente porque QueueParams
        solo se envian en respuesta a esta accion o al recargar colas.
        """
        if self.gestor_llamadas is None:
            return
        try:
            await self.gestor_llamadas.enviar_accion({"Action": "QueueStatus"})
        except Exception as error:
            self.logger.error(
                "Error al solicitar QueueStatus",
                contexto={"error": str(error)}
            )

    async def _refrescar_colas(self) -> None:
        """Repite QueueStatus mientras dure la conexion.

        Asterisk no avisa cuando cambian el nivel de servicio o las llamadas
        que salen de la cola por tiempo agotado: hay que volver a preguntar.
        """
        while True:
            await asyncio.sleep(self.intervalo_colas)
            if not self._conectado:
                return
            await self._solicitar_queue_status()

    async def leer_eventos(self) -> AsyncIterator[Dict[str, Any]]:
        """Itera sobre los eventos AMI entrantes de forma asincrona.

        Los eventos se obtienen de la cola interna que es
        alimentada por los callbacks registrados en AMI.

        Yields:
            Diccionario con los datos normalizados del evento.

        Raises:
            ConnectionError: Si la conexion se pierde.
        """
        while self._conectado:
            try:
                evento = await asyncio.wait_for(
                    self._cola_eventos.get(),
                    timeout=1.0
                )
                yield evento
            except asyncio.TimeoutError:
                continue
            except asyncio.QueueEmpty:
                continue
            except Exception as error:
                self.logger.error(
                    "Error en lectura de eventos",
                    contexto={"error": str(error)}
                )
                self._conectado = False
                raise ConnectionError("Conexion perdida durante lectura de eventos") from error

        raise ConnectionError("Conexion AMI finalizada")

    def _registrar_manejadores_eventos(self) -> None:
        """Registra callbacks para eventos de ciclo de vida de llamadas,
        colas (Queue), CDR y calidad de voz (RTCP).

        Una llamada usa varios canales. Solo se sigue el principal
        (Uniqueid igual a Linkedid): los demas son las patas de destino
        y contarlas duplicaria cada llamada.
        """
        # No hacer nada si no hay gestor de llamadas
        if self.gestor_llamadas is None:
            return

        # Referencia local al gestor para evitar accesos repetidos
        gestor = self.gestor_llamadas

        # Newchannel: Asterisk crea un canal (nueva llamada entrante/saliente)
        @gestor.al_evento("Newchannel")
        async def _manejar_nuevo_canal(mensaje: Mensaje) -> None:
            id_unico = mensaje.get("Uniqueid")
            if not self._es_canal_principal(mensaje):
                self._canales_secundarios[id_unico] = None
                if len(self._canales_secundarios) > 5000:
                    self._canales_secundarios.popitem(last=False)
                return
            self._inicio_llamadas[id_unico] = time.monotonic()
            self._encolar_evento({
                "tipo": "NewChannel",
                "id_unico": id_unico,
                "canal": mensaje.get("Channel"),
                "origen": mensaje.get("CallerIDNum"),
                "destino": mensaje.get("Exten"),
                "contexto": mensaje.get("Context"),
                "estado": mensaje.get("ChannelStateDesc"),
            })

        # DialBegin: Asterisk esta marcando el destino
        @gestor.al_evento("DialBegin")
        async def _manejar_dial(mensaje: Mensaje) -> None:
            id_unico = mensaje.get("Uniqueid")
            # Sin canal de origen es un Originate, no un desvio de una llamada
            if not id_unico or not self._es_canal_principal(mensaje):
                return
            evento = {
                "tipo": "Dial",
                "id_unico": id_unico,
                "canal_origen": mensaje.get("Channel"),
                "canal_destino": mensaje.get("DestChannel"),
                "destino_id_unico": mensaje.get("DestUniqueid"),
            }
            # El numero marcado ya llego en Newchannel. Dentro de un macro
            # Exten vale "s", asi que solo se usa si no se vio el inicio.
            if id_unico not in self._inicio_llamadas:
                evento["origen"] = mensaje.get("CallerIDNum")
                evento["destino"] = mensaje.get("DestCallerIDNum") or mensaje.get("Exten")
            self._encolar_evento(evento)

        # Newstate Up: la llamada fue respondida (Asterisk no emite un evento Answer)
        @gestor.al_evento("Newstate")
        async def _manejar_respuesta(mensaje: Mensaje) -> None:
            if mensaje.get("ChannelStateDesc") != "Up" or not self._es_canal_principal(mensaje):
                return
            # En una tarea aparte: la respuesta llega por el mismo lector que espera aqui
            tarea = asyncio.create_task(
                self._consultar_reloj_rtp(mensaje.get("Uniqueid"), mensaje.get("Channel"))
            )
            self._tareas.add(tarea)
            tarea.add_done_callback(self._tareas.discard)
            self._encolar_evento({
                "tipo": "Answer",
                "id_unico": mensaje.get("Uniqueid"),
                "canal": mensaje.get("Channel"),
                "origen": mensaje.get("CallerIDNum"),
            })

        # Hangup: la llamada termino (quien sea que haya colgado)
        @gestor.al_evento("Hangup")
        async def _manejar_cuelgue(mensaje: Mensaje) -> None:
            if not self._es_canal_principal(mensaje):
                return
            id_unico = mensaje.get("Uniqueid")
            # Hangup no informa la duracion: se mide desde Newchannel
            inicio = self._inicio_llamadas.pop(id_unico, None)
            self._reloj_llamadas.pop(id_unico, None)
            duracion = 0 if inicio is None else round(time.monotonic() - inicio)
            self._encolar_evento({
                "tipo": "Hangup",
                "id_unico": id_unico,
                "canal": mensaje.get("Channel"),
                "origen": mensaje.get("CallerIDNum"),
                "duracion": str(duracion),
                "causa": mensaje.get("Cause-txt"),
                "codigo_causa": mensaje.get("Cause"),
            })

        # --- EVENTOS DE COLA (QUEUE) ---

        # QueueParams: parametros y estado actual de una cola
        @gestor.al_evento("QueueParams")
        async def _manejar_queue_params(mensaje: Mensaje) -> None:
            # Sin llamadas Asterisk informa 0 %, que pareceria el peor servicio posible
            sin_llamadas = mensaje.get("Completed") == "0" and mensaje.get("Abandoned") == "0"
            nivel_servicio = "100" if sin_llamadas else mensaje.get("ServicelevelPerf", "0")
            self._encolar_evento({
                "tipo": "QueueParams",
                "cola": mensaje.get("Queue", ""),
                "max": mensaje.get("Max", "0"),
                "estrategia": mensaje.get("Strategy", ""),
                "llamadas_en_cola": mensaje.get("Calls", "0"),
                # Porcentaje atendido dentro del objetivo (ServiceLevel es el objetivo en segundos)
                "nivel_servicio": nivel_servicio,
                "llamadas_nivel_servicio": nivel_servicio,
                "tiempo_espera_mas_antiguo": mensaje.get("Holdtime", "0"),
            })

        # QueueCallerJoin: una llamada entra a la cola.
        # QueueEntry: llamada que ya esperaba al conectar (respuesta a QueueStatus).
        @gestor.al_evento("QueueCallerJoin", "QueueEntry")
        async def _manejar_queue_entry(mensaje: Mensaje) -> None:
            self._encolar_evento({
                "tipo": "QueueEntry",
                "cola": mensaje.get("Queue", ""),
                "posicion": mensaje.get("Position", "0"),
                "origen": mensaje.get("CallerIDNum", ""),
                "id_unico": mensaje.get("Uniqueid", ""),
                "tiempo_espera": mensaje.get("Wait", "0"),
            })

        # QueueMember: estado de un agente miembro de una cola
        @gestor.al_evento("QueueMember")
        async def _manejar_queue_member(mensaje: Mensaje) -> None:
            self._encolar_evento({
                "tipo": "QueueMember",
                "cola": mensaje.get("Queue", ""),
                "nombre": mensaje.get("Name", ""),
                "interface": mensaje.get("Location", ""),
                "estado": mensaje.get("Status", "0"),
                "pausado": mensaje.get("Paused", "0"),
                "penalty": mensaje.get("Penalty", "0"),
                "miembro_id": mensaje.get("Location", ""),
            })

        # QueueCallerAbandon: un cliente cuelga mientras espera en cola
        @gestor.al_evento("QueueCallerAbandon")
        async def _manejar_queue_abandono(mensaje: Mensaje) -> None:
            self._encolar_evento({
                "tipo": "QueueCallerAbandon",
                "cola": mensaje.get("Queue", ""),
                "id_unico": mensaje.get("Uniqueid", ""),
                "origen": mensaje.get("CallerIDNum", ""),
                "tiempo_espera": mensaje.get("HoldTime", "0"),
            })

        # AgentConnect: llamada en cola conectada a un agente
        @gestor.al_evento("AgentConnect")
        async def _manejar_agent_connect(mensaje: Mensaje) -> None:
            self._encolar_evento({
                "tipo": "AgentConnect",
                "cola": mensaje.get("Queue", ""),
                "id_unico": mensaje.get("Uniqueid", ""),
                "origen": mensaje.get("CallerIDNum", ""),
                "agente": mensaje.get("MemberName", ""),
                "tiempo_espera": mensaje.get("HoldTime", "0"),
                "puente_id_unico": mensaje.get("DestUniqueid", ""),
            })

        # AgentComplete: llamada en cola finalizada por el agente
        @gestor.al_evento("AgentComplete")
        async def _manejar_agent_complete(mensaje: Mensaje) -> None:
            self._encolar_evento({
                "tipo": "AgentComplete",
                "cola": mensaje.get("Queue", ""),
                "id_unico": mensaje.get("Uniqueid", ""),
                "agente": mensaje.get("MemberName", ""),
                "tiempo_espera": mensaje.get("HoldTime", "0"),
                "tiempo_conversacion": mensaje.get("TalkTime", "0"),
                "motivo": mensaje.get("Reason", ""),
            })

        # AgentRingNoAnswer: el agente no respondio la llamada de cola
        @gestor.al_evento("AgentRingNoAnswer")
        async def _manejar_agent_no_answer(mensaje: Mensaje) -> None:
            self._encolar_evento({
                "tipo": "AgentRingNoAnswer",
                "cola": mensaje.get("Queue", ""),
                "id_unico": mensaje.get("Uniqueid", ""),
                "agente": mensaje.get("MemberName", ""),
                "tiempo_ring": mensaje.get("RingTime", "0"),
            })

        # QueueMemberStatus: cambio de estado de un agente en cola
        @gestor.al_evento("QueueMemberStatus")
        async def _manejar_member_status(mensaje: Mensaje) -> None:
            self._encolar_evento({
                "tipo": "QueueMemberStatus",
                "cola": mensaje.get("Queue", ""),
                "nombre": mensaje.get("MemberName", ""),
                "interface": mensaje.get("Interface", ""),
                "estado": mensaje.get("Status", "0"),
                "pausado": mensaje.get("Paused", "0"),
            })

        # QueueMemberPause: agente pausado o despausado en cola
        @gestor.al_evento("QueueMemberPause")
        async def _manejar_member_paused(mensaje: Mensaje) -> None:
            self._encolar_evento({
                "tipo": "QueueMemberPaused",
                "cola": mensaje.get("Queue", ""),
                "nombre": mensaje.get("MemberName", ""),
                "interface": mensaje.get("Interface", ""),
                "estado": mensaje.get("Status", "0"),
                "pausado": mensaje.get("Paused", "0"),
                "motivo": mensaje.get("PausedReason", ""),
            })

        # --- EVENTOS SIP ---

        # PeerStatus: cambio de estado de un peer SIP (registrado/no registrado)
        @gestor.al_evento("PeerStatus")
        async def _manejar_peer_status(mensaje: Mensaje) -> None:
            self._encolar_evento({
                "tipo": "PeerStatus",
                "origen": mensaje.get("Peer", ""),
                "estado": mensaje.get("PeerStatus", ""),
                "codigo_respuesta": mensaje.get("Time", ""),
                "direccion": mensaje.get("Address", ""),
            })

        # Registry: estado de registro a troncal SIP
        @gestor.al_evento("Registry")
        async def _manejar_registry(mensaje: Mensaje) -> None:
            self._encolar_evento({
                "tipo": "Registry",
                "origen": mensaje.get("Domain", ""),
                "estado": mensaje.get("Status", ""),
                "codigo_respuesta": mensaje.get("Cause", ""),
                "dominio": mensaje.get("Domain", ""),
                "usuario": mensaje.get("Username", ""),
            })

        # --- EVENTO CDR ---

        # Cdr: registro detallado de llamada al finalizar
        @gestor.al_evento("Cdr")
        async def _manejar_cdr(mensaje: Mensaje) -> None:
            id_unico = mensaje.get("UniqueID")
            if id_unico in self._canales_secundarios:
                return
            self._encolar_evento({
                "tipo": "Cdr",
                "id_unico": id_unico,
                "origen": mensaje.get("Source"),
                "destino": mensaje.get("Destination"),
                "canal": mensaje.get("Channel"),
                "canal_destino": mensaje.get("DestinationChannel"),
                "contexto": mensaje.get("DestinationContext"),
                "origen_clid": mensaje.get("CallerID"),
                "inicio": self._fecha_iso(mensaje.get("StartTime")),
                "respuesta": self._fecha_iso(mensaje.get("AnswerTime")),
                "fin": self._fecha_iso(mensaje.get("EndTime")),
                "duracion": mensaje.get("Duration", "0"),
                "duracion_facturable": mensaje.get("BillableSeconds", "0"),
                "disposition": mensaje.get("Disposition"),
                "codigo_cuenta": mensaje.get("AccountCode"),
                "ultima_app": mensaje.get("LastApplication"),
                "ultimos_datos": mensaje.get("LastData"),
            })

        # --- EVENTO QoS (RTCP) ---

        # RTCPReceived: reporte RTCP con calidad de voz
        @gestor.al_evento("RTCPReceived")
        async def _manejar_rtcp(mensaje: Mensaje) -> None:
            id_unico = mensaje.get("Uniqueid")
            if id_unico not in self._inicio_llamadas or not mensaje.get("Report0FractionLost"):
                return
            reloj = self._reloj_llamadas.get(id_unico)
            ip, _, puerto = mensaje.get("From").rpartition(":")
            self._encolar_evento({
                "tipo": "RTCPReceived",
                "id_unico": id_unico,
                # RFC 3550: fraccion en 1/256 -> porcentaje
                "fraccion_perdida": self._escalar(mensaje.get("Report0FractionLost"), 100 / 256),
                # Unidades del reloj RTP -> ms. Sin codec conocido no se informa.
                "jitter": self._escalar(mensaje.get("Report0IAJitter"), 1000 / reloj) if reloj else "",
                # Segundos -> ms
                "rtt": self._escalar(mensaje.get("RTT"), 1000),
                "ssrc": mensaje.get("SSRC"),
                "fuente_ip": ip,
                "fuente_puerto": puerto,
                "canal": mensaje.get("Channel"),
            })

        # --- EVENTOS DEL SISTEMA ASTERISK (IT/VoIP) ---

        # ModuleLoad: Asterisk carga o descarga un modulo
        @gestor.al_evento("ModuleLoad")
        async def _manejar_module_load(mensaje: Mensaje) -> None:
            self._encolar_evento({
                "tipo": "ModuleLoad",
                "modulo": mensaje.get("Module", ""),
                "estado": mensaje.get("Status", ""),
            })

        # ConfigReload: recarga de configuracion
        @gestor.al_evento("ConfigReload")
        async def _manejar_config_reload(mensaje: Mensaje) -> None:
            self._encolar_evento({
                "tipo": "ConfigReload",
                "modulo": mensaje.get("Module", ""),
                "estado": mensaje.get("Status", ""),
            })

        # Reload: evento de recarga generico
        @gestor.al_evento("Reload")
        async def _manejar_reload(mensaje: Mensaje) -> None:
            self._encolar_evento({
                "tipo": "Reload",
                "modulo": mensaje.get("Module", ""),
                "mensaje": mensaje.get("Message", ""),
            })

        # ExtensionStatus: cambio de estado de una extension
        @gestor.al_evento("ExtensionStatus")
        async def _manejar_extension_status(mensaje: Mensaje) -> None:
            status_map = {"0": "Idle", "1": "InUse", "2": "Busy", "4": "Unavailable", "8": "Ringing", "16": "Hold"}
            raw = mensaje.get("Status", "0")
            self._encolar_evento({
                "tipo": "ExtensionStatus",
                "extension": mensaje.get("Exten", ""),
                "contexto": mensaje.get("Context", ""),
                "estado": status_map.get(raw, raw),
                "codigo_estado": raw,
                "hint": mensaje.get("Hint", ""),
            })

        # DeviceStateChange: cambio de estado de un dispositivo
        @gestor.al_evento("DeviceStateChange")
        async def _manejar_device_state(mensaje: Mensaje) -> None:
            self._encolar_evento({
                "tipo": "DeviceStateChange",
                "dispositivo": mensaje.get("Device", ""),
                "estado": mensaje.get("State", ""),
            })

        # Alarm: alarma del sistema Asterisk
        @gestor.al_evento("Alarm")
        async def _manejar_alarma(mensaje: Mensaje) -> None:
            self._encolar_evento({
                "tipo": "Alarm",
                "clase_alarma": mensaje.get("Alarm", ""),
                "nivel": mensaje.get("Level", ""),
                "info_adicional": mensaje.get("AdditionalInfo", ""),
            })

        # AlarmClear: limpieza de alarma
        @gestor.al_evento("AlarmClear")
        async def _manejar_alarma_clear(mensaje: Mensaje) -> None:
            self._encolar_evento({
                "tipo": "AlarmClear",
                "clase_alarma": mensaje.get("Alarm", ""),
                "info_adicional": mensaje.get("AdditionalInfo", ""),
            })

        # FullyBooted: Asterisk ha iniciado completamente
        @gestor.al_evento("FullyBooted")
        async def _manejar_fully_booted(mensaje: Mensaje) -> None:
            self._encolar_evento({
                "tipo": "FullyBooted",
                "estado": "Booted",
                "version_asterisk": mensaje.get("Uptime", ""),
            })

        # Shutdown: Asterisk se esta apagando
        @gestor.al_evento("Shutdown")
        async def _manejar_shutdown(mensaje: Mensaje) -> None:
            self._encolar_evento({
                "tipo": "Shutdown",
                "estado": "Shutdown",
                "apagado_remoto": mensaje.get("Shutdown", "false"),
                "razon": mensaje.get("Restart", "false"),
            })

        # ContactStatus (PJSIP): estado de registro de contactos
        @gestor.al_evento("ContactStatus")
        async def _manejar_contact_status(mensaje: Mensaje) -> None:
            self._encolar_evento({
                "tipo": "ContactStatus",
                "origen": mensaje.get("EndpointName") or mensaje.get("AOR"),
                "estado": mensaje.get("ContactStatus", ""),
                "direccion": mensaje.get("URI", ""),
            })

    def _es_canal_principal(self, mensaje: Mensaje) -> bool:
        id_unico = mensaje.get("Uniqueid")
        # Una transferencia puede cambiar el Linkedid a mitad de la llamada:
        # vale lo decidido en Newchannel.
        if id_unico in self._inicio_llamadas:
            return True
        if id_unico in self._canales_secundarios:
            return False
        return id_unico == mensaje.get("Linkedid", id_unico)

    async def _consultar_reloj_rtp(self, id_unico: str, canal: str) -> None:
        """Averigua el codec del canal; RTCPReceived no lo informa."""
        if self.gestor_llamadas is None:
            return
        try:
            respuesta = await self.gestor_llamadas.enviar_accion({
                "Action": "Getvar", "Channel": canal, "Variable": "CHANNEL(audionativeformat)",
            })
        except ConnectionError:
            return
        # Ejemplos: "ulaw", "(ulaw|alaw)"
        codecs = respuesta.get("Value").strip("()").split("|")
        relojes = {RELOJ_RTP.get(codec) for codec in codecs}
        reloj = relojes.pop() if len(relojes) == 1 else None
        if reloj and id_unico in self._inicio_llamadas:
            self._reloj_llamadas[id_unico] = reloj

    @staticmethod
    def _fecha_iso(fecha: str) -> str:
        """Fecha del CDR (hora local de Asterisk, sin zona) a ISO 8601 con zona.

        Supone que el agente y Asterisk comparten zona horaria.
        """
        try:
            return datetime.datetime.strptime(fecha, "%Y-%m-%d %H:%M:%S").astimezone().isoformat()
        except ValueError:
            return ""

    @staticmethod
    def _escalar(valor: str, factor: float) -> str:
        try:
            return f"{float(valor) * factor:.2f}"
        except ValueError:
            return "0"

    def _encolar_evento(self, evento: Dict[str, Any]) -> None:
        """Encola un evento en la cola interna para procesamiento.

        Args:
            evento: Diccionario con los datos normalizados del evento.
        """
        try:
            # put_nowait inserta sin bloquear (la cola es ilimitada)
            self._cola_eventos.put_nowait(evento)
            # Loggear a nivel DEBUG el evento encolado
            self.logger.depuracion(
                "Evento encolado",
                contexto={"tipo": evento.get("tipo", "desconocido")}
            )
        except Exception as error:
            # Error poco probable (cola ilimitada), pero capturado por seguridad
            self.logger.error(
                "Error al encolar evento",
                contexto={"error": str(error), "tipo": evento.get("tipo")}
            )

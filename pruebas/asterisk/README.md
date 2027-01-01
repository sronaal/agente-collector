# Centrales Asterisk de prueba

Levanta en tu computador dos centrales Asterisk 20 independientes y un proveedor SIP simulado, para probar CallMetric con llamadas SIP y audio reales sin una central de verdad.

| Contenedor | Qué es | AMI |
|---|---|---|
| `central-norte` | Central con las colas `soporte-norte` y `ventas-norte` | `127.0.0.1:5038` |
| `central-sur` | Central con las colas `soporte-sur` y `ventas-sur` | `127.0.0.1:5039` |
| `proveedor` | Hace de operador, de clientes que llaman y de teléfonos de los agentes | no publicado |

Usuario AMI `callmetric`, clave `callmetric_local`. Los puertos solo se abren en tu propio equipo. No uses esta configuración en un servidor.

## Levantar

Necesitas Docker con Compose v2. Desde esta carpeta:

```bash
docker compose up -d --wait
./llamar.sh norte atendida
docker compose exec central-norte asterisk -rx "queue show"
```

Si los puertos 5038 o 5039 están ocupados, copia `.env.example` a `.env` y cámbialos antes de levantar.

## Conectar con CallMetric

1. Arranca el backend y el frontend, e instala las dependencias del agente en la raíz de este repositorio:
   ```bash
   python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
   ```
2. En CallMetric registra dos centrales, por ejemplo "Central Norte" y "Central Sur". Cada una te da un `AGENT_ID`.
3. Arranca un agente por central, cada uno en su terminal:
   ```bash
   ./agente.sh norte <AGENT_ID de Central Norte>
   ./agente.sh sur <AGENT_ID de Central Sur>
   ```

El agente busca el backend en `http://localhost:8080`. Para otra dirección: `BACKEND_URL=http://... ./agente.sh norte <AGENT_ID>`.

## Generar llamadas

```bash
./llamar.sh norte atendida 3   # tres clientes llaman a soporte y los atienden
./llamar.sh sur abandonada     # llaman a ventas, nadie contesta y cuelgan
./llamar.sh norte saliente     # la extensión 101 llama a un celular
./llamar.sh sur ocupada        # la extensión 101 llama a un celular ocupado
./llamar.sh trafico            # llamadas variadas a ambas hasta Ctrl+C
```

## Simular fallas

| Falla | Provocar | Recuperar |
|---|---|---|
| Se cae una central | `docker compose stop central-sur` | `docker compose start central-sur` |
| Se caen la troncal y las extensiones de ambas | `docker compose stop proveedor` | `docker compose start proveedor` |
| Una central se congela | `docker compose pause central-sur` | `docker compose unpause central-sur` |

El agente reintenta la conexión 10 veces, unos minutos en total. Si la central estuvo caída más tiempo, vuelve a ejecutar `agente.sh`.

## Apagar

```bash
docker compose down -v
```

## Límites

- CPU, memoria y disco que muestra CallMetric son los de tu computador, porque el agente corre fuera de los contenedores.
- No incluye la base MySQL de FreePBX, así que los reportes históricos de CDR quedan desactivados.
- Las colas y los agentes tienen nombres distintos en cada central a propósito: CallMetric mezcla los datos si se repiten dentro de una empresa.

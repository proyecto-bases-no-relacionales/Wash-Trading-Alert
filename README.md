<img width="708" height="282" alt="image" src="https://github.com/user-attachments/assets/bda7d442-9e62-46f9-842a-320ca09c1aee" />

# Detección de Wash Trading
Proyecto final de la materia de Bases de Datos No Relacionales en el periodo Otoño 2026.
[Detección de indicios de wash trading con Binance.pdf](https://github.com/user-attachments/files/36557555/Deteccion.de.indicios.de.wash.trading.con.Binance.pdf)

## Tabla de Contenidos

- [Integrantes del Equipo](#integrantes-del-equipo)
- [Enlaces a las APIs y Documentación](#enlaces-a-las-apis-y-documentación)
- [Estructura del Repositorio](#estructura-del-repositorio)
- [Resumen del Stream de Datos](#resumen-del-stream-de-datos)
- [Arquitectura del sistema](#arquitectura-del-sistema)
- [Consumidor de Datos](#consumidor-de-datos)
- [Cómo Ejecutar el Proyecto](#cómo-ejecutar-el-proyecto)
- [Optimización y validación de la capa de ingesta](#optimización-y-validación-de-la-capa-de-ingesta)
- [Hadoop/HDFS — Almacenamiento distribuido](#hadoophdfs--almacenamiento-distribuido)
- [Hive e Integración de Datos — Capa Analítica](#hive-e-integración-de-datos--capa-analítica)
- [Análisis de Resultados, Hallazgos y Trazabilidad del Dato](#análisis-de-resultados-hallazgos-y-trazabilidad-del-dato)

## Integrantes del Equipo

| Nombre Completo | Clave Única | GitHub |
| :--- | :--- | :--- |
| Luis Fernando Reyes Altamirano | 214734 | [LuisRyes](https://github.com/LuisRyes) |
| Sofia Velazquez Velazquez | 222048 | [sofivelqz](https://github.com/sofivelqz) |
| Diego Haro Sandoval | 209688 | [DiegoHaroS](https://github.com/DiegoHaroS) |
| David Corzo Sánchez Ortiz | 217820 | [dacorzo](https://github.com/dacorzo) |

## Enlaces a las APIs y Documentación

- **Documentación Oficial de Binance Spot WebSockets:** [Binance WebSocket Streams Documentation](https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams)
- **Especificación de Aggregate Trades (`aggTrade`):** [Binance aggTrade Streams](https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams#aggregate-trade-streams)
- **Especificación de Individual Symbol Book Ticker (`bookTicker`):** [Binance bookTicker Streams](https://developers.binance.com/en/docs/catalog/core-trading-spot-trading/api/ws-streams/~#book-ticker)
- **Base WebSocket Endpoint:** `wss://stream.binance.com:9443/ws/<symbol>@aggTrade`
- **Endpoint Multiplexado (Stream Combinado):**  
  `wss://stream.binance.com:9443/stream?streams=btcusdt@aggTrade/btcusdt@bookTicker/ethusdt@aggTrade/ethusdt@bookTicker/bnbusdt@aggTrade/bnbusdt@bookTicker/solusdt@aggTrade/solusdt@bookTicker/xrpusdt@aggTrade/xrpusdt@bookTicker`

## Estructura del Repositorio

```text
proyecto-final/
│
├── README.md                              # Documentación general del proyecto
├── architecture.md                        # Resumen del diagrama de arquitectura
├── requirements.txt                       # Dependencias de Python
├── .env.example                           # Plantilla de variables de entorno (RBAC)
├── .gitignore                             # Archivos excluidos del control de versiones
│
├── docs/                                  # Gráficas analíticas, diagramas, linaje y guía
│   ├── charts/                            # Visualizaciones PNG generadas desde Hive (Q2–Q6)
│   ├── images/                            # Diagramas de arquitectura del pipeline y Medallion
│   ├── data_lineage.md                    # Trazabilidad de un evento real en las 4 capas (Q7)
│   ├── guion_presentacion.md              # Guion de exposición final
│   └── project_context.md                 # Estado consolidado y contratos técnicos
│
├── infrastructure/                        # Clúster distribuido MongoDB CP (Etapa 2)
│   ├── docker-compose.yml                 # 3 config servers + 2 shards (3 nodos c/u) + mongos
│   ├── init-cluster.sh                    # Inicialización de replica sets, sharding y RBAC
│   └── test-access.sh                     # Demostración automatizada de control de accesos
│
├── ingestion/                             # Capa de ingesta en tiempo real (Etapa 3)
│   ├── explore_stream.py                  # Medición inicial de caudal en 60 segundos
│   ├── consumer.py                        # WebSocket multiplexado, batches, reconexión y métricas
│   ├── prueba_continuidad.sh / .ps1       # Auditoría de continuidad de IDs aggTrade ($setWindowFields)
│   └── prueba_failover.sh / .ps1          # Prueba automatizada de alta disponibilidad y failover
│
├── hadoop/                                # Almacenamiento distribuido HDFS (Etapa 4)
│   ├── docker-compose.yml                 # NameNode + 2 DataNodes (replicación 2, red pipeline_net)
│   ├── config/                            # core-site.xml y hdfs-site.xml
│   └── README.md                          # Operación y verificación de HDFS
│
├── dashboard/                             # Interfaz gráfica web de monitoreo en vivo (:8050)
│   ├── app.py                             # Servidor ligero Python + APIs de estado, RBAC y failover
│   ├── static/index.html                  # UI en tiempo real (16 nodos, tickers, consola y Q1–Q7)
│   └── README.md                          # Guía rápida del monitor visual
│
└── analytics/                             # Capa analítica OLAP con Apache Hive 4 (Etapas 4 y 5)
    ├── Dockerfile.hive                    # Imagen Hive 4.0.0 + driver JDBC PostgreSQL
    ├── docker-compose.hive.yml            # PostgreSQL Metastore + Hive Metastore + HiveServer2
    ├── conf/                              # core-site.xml, hdfs-site.xml, hive-site.xml, tez-site.xml
    ├── data/token_metadata.csv            # Dataset estático para enriquecimiento de activos
    ├── 01_create_raw_tables.sql           # Tablas externas RAW (Bronze) sobre HDFS
    ├── 02_clean_and_transform.sql         # Limpieza, enriquecimiento y features_1min en Parquet
    ├── 03_analytical_queries.sql          # 7 consultas analíticas complejas y linaje (Q1–Q7)
    ├── 04_validate_wash_trading.sql       # Validación controlada con wash trading sintético
    ├── export_to_hdfs.sh                  # Exportación MongoDB (analyst) → HDFS
    ├── verify_hive.sh                     # Construcción y conteo de capas RAW y Parquet
    ├── run_analysis.sh                    # Ejecución de Q1–Q7 y exportación de resultados
    ├── generate_charts.py                 # Generación automática de gráficas PNG y linaje
    ├── run_pipeline.sh                    # Orquestador integral end-to-end (--validate)
    ├── demo_exam.sh                       # Script rápido de demostración en vivo
    └── README.md                          # Documentación operativa del módulo analítico
```

## Resumen del Stream de Datos

El primer stream seleccionado corresponde a los **Trades Agregados (`aggTrade`)** de Binance Spot, el exchange de activos digitales con mayor volumen de negociación global. Proporciona un flujo continuo y en tiempo real de transacciones de compra y venta ejecutadas en el mercado al contado.

Un trade agregado consolida automáticamente múltiples transacciones individuales ejecutadas por una misma orden tomadora (*taker*) al mismo nivel de precio y timestamp dentro del libro de órdenes, optimizando el ancho de banda y la fidelidad del flujo transaccional. La información capturada incluye precios de ejecución, volúmenes de mercado, marcas de tiempo en milisegundos, identificadores unívocos de trade y el rol del comprador (*maker* vs. *taker*).

Adicionalmente, agregamos el stream **bookTicker**, el cual emite en tiempo real el cambio entre el mejor precio de compra y venta del libro de órdenes. Nos permite medir el spread y ver si el volumen tiene un impacto real en el precio del activo, algo clave para detectar un volumen artificial.

**Propósito del Proyecto:**  
Uno de los principales riesgos a los que se enfrentan los mercados de criptoactivos es el _wash trading_: operaciones que un mismo actor realiza consigo mismo para inflar la actividad de un activo de manera artificial para distorsionar las señales utilizadas por analistas y reguladores. El proyecto construye un pipeline distribuido que captura en tiempo real las operaciones de `BTCUSDT`, `ETHUSDT`, `BNBUSDT`, `SOLUSDT` y `XRPUSDT`.
Existen varias señales que permiten identificar patrones anómalos que generalmente están asociados a un volumen artificial: series de operaciones con tamaños idénticos, periodicidad sospechosa, volumen elevado sin impacto en el precio o spread, desbalances raros entre compradores y vendedores. Además de identificar posibles fraudes, el resultado es un indicador de calidad de volumen por activo (`Q5`).

### Cumplimiento de Criterios del Stream

- **Datos Reales:** Transacciones monetarias de mercado ejecutadas en vivo en Binance Spot.
- **Caudal Mínimo ($\ge 1$ evento/segundo):** Al consumir pares de alta liquidez en modo multiplexado, el flujo promedio supera decenas a cientos de eventos por segundo, cumpliendo el umbral mínimo exigido.
- **Atributos por Evento ($\ge 10$ atributos):** Combinando ambos streams se obtienen 14 atributos con valor analítico (excluyendo e, constante, y M, reservado por Binance), superando el mínimo de 10.

### Origen y Autoría

- **Entidad Responsable:** Binance Holdings Ltd. (plataforma global de intercambio de criptoactivos Binance.com).
- **Mecanismo de Recolección y Generación:**  
  La información se origina directamente en el *Matching Engine* centralizado de Binance, alojado en sus centros de datos de ultra baja latencia. Este motor empareja órdenes de compra y venta (*limit* y *market orders*) en microsegundos dentro del libro de órdenes (*order book*).
- **Transmisión y Acceso Público:**  
  Una vez ejecutadas y consolidadas las transacciones individuales generadas por una misma orden tomadora (*taker*), el sistema serializa el evento y lo emite en tiempo real a través de WebSockets sobre TCP/TLS. Binance expone este flujo de forma pública, abierta y gratuita, permitiendo la ingesta continua de datos de mercado sin requerir llaves de autenticación (API Keys) para la escucha de eventos.

### Diccionario de Datos

El stream de transacciones agregadas (`aggTrade`) emite eventos en formato JSON con la siguiente estructura oficial:

```json
{
  "e": "aggTrade",
  "E": 1672515782136,
  "s": "BNBBTC",
  "a": 12345,
  "p": "0.001",
  "q": "100",
  "f": 100,
  "l": 105,
  "T": 1672515782136,
  "m": true,
  "M": true
}
```

Por otro lado, el stream bookTicker sigue la siguiente estructura:

```json
{
  "u": 400900217,
  "s": "BNBUSDT",
  "b": "25.35190000",
  "B": "31.21000000",
  "a": "25.36520000",
  "A": "40.66000000"
}
```

A continuación se detalla la definición técnica y el significado de cada uno de los 11 atributos en aggTrade:

| Atributo | Nombre | Tipo de Dato | Definición Técnica / Significado |
| :--- | :--- | :--- | :--- |
| `e` | Event Type | String | Identificador del tipo de evento emitido por el stream (constante: `"aggTrade"`). |
| `E` | Event Time | Integer (int64) | Marca de tiempo Unix en milisegundos en la que el gateway emitió el evento. |
| `s` | Symbol | String | Par o ticker financiero negociado (ej. `"BNBBTC"`, `"BTCUSDT"`). |
| `a` | Aggregate Trade ID | Integer (int64) | Identificador numérico secuencial único asignado al trade agregado. |
| `p` | Price | String (Float) | Precio unitario al que se ejecutó la operación (transmitido en texto para preservar precisión decimal). |
| `q` | Quantity | String (Float) | Cantidad o volumen transaccionado del activo base (transmitido en texto para preservar precisión decimal). |
| `f` | First Trade ID | Integer (int64) | Identificador del primer trade individual consolidado en este lote. |
| `l` | Last Trade ID | Integer (int64) | Identificador del último trade individual consolidado en este lote. |
| `T` | Trade Time | Integer (int64) | Marca de tiempo Unix en milisegundos en la que ocurrió el emparejamiento físico en el matching engine. |
| `m` | Is Buyer Maker | Boolean | Indicador del rol de mercado: `true` si la orden compradora era pasiva preexistente (*maker*); `false` si el comprador tomó la liquidez (*taker*). |
| `M` | Ignore | Boolean | Atributo reservado por Binance para retrocompatibilidad interna (sin valor analítico). |

Y los atributos de bookTicker:

| Atributo | Nombre | Tipo de Dato | Definición Técnica / Significado |
| :--- | :--- | :--- | :--- |
| `u` | Order Book Update ID | Integer (int64) | Identificador numérico secuencial de la actualización del libro de órdenes. Permite ordenar los eventos y detectar actualizaciones faltantes. |
| `s` | Symbol | String | Par o ticker financiero negociado (ej. `"BTCUSDT"`, `"ETHUSDT"`). |
| `b` | Best Bid Price | String (Float) | Mejor precio de compra vigente en el libro de órdenes, es decir, el precio más alto que algún participante está dispuesto a pagar (transmitido en texto para preservar precisión decimal). |
| `B` | Best Bid Quantity | String (Float) | Cantidad del activo base disponible al mejor precio de compra (transmitido en texto para preservar precisión decimal). |
| `a` | Best Ask Price | String (Float) | Mejor precio de venta vigente en el libro de órdenes, es decir, el precio más bajo al que algún participante está dispuesto a vender (transmitido en texto para preservar precisión decimal). *Nota: no confundir con el atributo `a` (Aggregate Trade ID) del stream aggTrade.* |
| `A` | Best Ask Quantity | String (Float) | Cantidad del activo base disponible al mejor precio de venta (transmitido en texto para preservar precisión decimal). |

### Clasificación de Variables

Los atributos de ambos streams se clasifican según la naturaleza de los datos que representan:

| Clasificación | aggTrade | bookTicker | Cantidad |
| :--- | :--- | :--- | :--- |
| Cuantitativas | `p` (Price), `q` (Quantity) | `b` (Best Bid Price), `B` (Best Bid Qty), `a` (Best Ask Price), `A` (Best Ask Qty) | 6 |
| Cualitativas | `e` (Event Type), `s` (Symbol), `m` (Is Buyer Maker), `M` (Ignore) | `s` (Symbol) | 5 |
| Identificadores | `a` (Aggregate Trade ID), `f` (First Trade ID), `l` (Last Trade ID) | `u` (Order Book Update ID) | 4 |
| Temporales | `E` (Event Time), `T` (Trade Time) | Ninguno | 2 |
| Texto no estructurado | Ninguno | Ninguno | 0 |
| **Total** | **11** | **6** | **17** |

Los atributos `a`, `f` y `l` son valores enteros, pero su función es identificar registros por lo que no se consideran atributos cuantitativos. Aunque `p` y `q` se transmiten como cadenas de texto, representan valores numéricos que pueden convertirse para hacer cálculos.

Los atributos `E` y `T` son timestamps Unix expresados en milisegundos, lo cual permite ordenarlos cronológicamente y calcular latencias internas del exchange ($E - T$).

Ninguno de los streams contiene texto no estructurado, ya que todos sus atributos tienen un formato definido optimizado para baja latencia. En la capa analítica, estos eventos se cruzan con el dataset estático [`analytics/data/token_metadata.csv`](analytics/data/token_metadata.csv) (nombre del activo, red, categoría de proyecto y nivel de capitalización de mercado) para añadir contexto de negocio.

### Consideraciones Éticas

#### Datos sensibles

Los streams aggTrade y bookTicker no contienen datos personales ni información de identificación personal (PII). Ninguno de sus atributos identifica a una persona, cuenta o billetera: los campos `a`, `f` y `l` identifican operaciones internas del exchange y el campo `m` únicamente refleja la microestructura de la orden (maker vs. taker). Los datos provienen de un canal público de Binance que no requiere autenticación, por lo que no se accede a información privada ni financiera de usuarios específicos.

El único riesgo teórico radicaría en cruzar este flujo con datos externos desanonimizados; por ello, el enriquecimiento se limita exclusivamente a metadatos públicos de tokens y pares de trading ([`analytics/data/token_metadata.csv`](analytics/data/token_metadata.csv)), libres de PII. Asimismo, el acceso a los datos almacenados en la infraestructura no relacional está regulado mediante control de accesos basado en roles (RBAC; ver [Control de Accesos](#control-de-accesos)).

#### Sesgos

- **Selección de Instrumentos:** Se capturan únicamente los pares `BTCUSDT`, `ETHUSDT`, `BNBUSDT`, `SOLUSDT` y `XRPUSDT`, todos de alta liquidez. Por lo tanto, los patrones identificados reflejan el comportamiento de criptoactivos consolidados y no generalizan hacia activos de baja capitalización o baja liquidez.
- **Sesgo Temporal:** La recolección cubre un periodo acotado (ventanas en cuatro horas UTC distintas: `22:00`, `23:00`, `00:00` y `04:00`), por lo que las conclusiones reflejan las condiciones de volatilidad de ese régimen de mercado específico y no el comportamiento secular histórico.
- **Fuente Centralizada Única:** Los datos provienen exclusivamente del libro de órdenes de Binance Spot. Aunque Binance representa una cuota de mercado dominante, no consolida la totalidad del mercado global de criptoactivos ni el arbitraje con exchanges descentralizados (DEXs).
- **Pérdida de Paquetes en Red:** Fluctuaciones o desconexiones en la conexión WebSocket pueden generar lagunas transaccionales. Se utiliza el identificador secuencial `a` para auditar e identificar huecos temporales (ver `ingestion/prueba_continuidad.sh`), junto con reconexión automática del WebSocket.
- **Detección Probabilística:** El stream no incluye identificadores de cuentas, por lo que no es posible confirmar que dos operaciones provienen del mismo actor. La detección es estadística: una ventana marcada como anómala representa una sospecha, no una prueba de manipulación.

#### Dilemas Éticos

El proyecto se desarrolla con propósitos estrictamente académicos y analíticos. Sus resultados, indicadores de calidad de volumen y visualizaciones no constituyen en ningún momento asesoramiento financiero ni recomendaciones de inversión. El sistema opera como un pipeline de monitoreo pasivo; no ejecuta operaciones, no genera órdenes automáticas ni interactúa con capital real, mitigando riesgos de *front-running* o manipulación de mercado. Adicionalmente, el consumidor de datos se mantiene dentro de los límites de tasa de consumo (*rate limits*) y buenas prácticas del protocolo WebSocket de Binance para no generar sobrecargas en la infraestructura del proveedor.
Las anomalías detectadas no constituyen una acusación hacia ningún participante del mercado, y los resultados no deben presentarse como evidencia de fraude.

#### Conclusión

El riesgo ético en materia de privacidad y manejo de datos sensibles es mínimo debido a la naturaleza pública, agregada y anónima del stream de transacciones de mercado. Los principales aspectos de responsabilidad radican en la interpretación rigurosa de los sesgos de liquidez, la preservación de la integridad técnica del pipeline frente a posibles desconexiones y el uso puramente investigativo de los hallazgos analíticos.

## Arquitectura del sistema

![Arquitectura del Pipeline Distribuido](docs/images/pipeline_architecture.png)

```mermaid
flowchart LR
    B["Binance WebSocket<br/>aggTrade + bookTicker<br/>(5 pares)"] --> C["Consumidor Python<br/>ingestion/consumer.py"]
    C -->|"inserts<br/>w: majority"| M["mongos<br/>(router)"]

    subgraph MONGO["Capa de ingesta: MongoDB sharded cluster"]
        M --> CFG["Config servers<br/>cfgRS (3 nodos)"]
        M --> S1["Shard 1<br/>shard1RS<br/>(primario + 2 secundarios)"]
        M --> S2["Shard 2<br/>shard2RS<br/>(primario + 2 secundarios)"]
    end

    M -->|"usuario analyst<br/>(solo lectura)"| E["Exportación<br/>(mongoexport vía mongos)"]
    M -.->|"consultas en vivo<br/>(analyst)"| D["Dashboard web<br/>dashboard/app.py<br/>:8050"]

    subgraph OLAP["Capa analítica: Hadoop + Hive"]
        E --> H["HDFS<br/>raw_trades, raw_book"]
        H --> CL["Limpieza<br/>clean_trades, clean_book"]
        CL --> EN["Enriquecimiento<br/>+ datasets estáticos"]
        EN --> F["Transformación<br/>features_1min + anomaly_score"]
    end

    F --> R["Consultas analíticas<br/>y hallazgos"]
```

- **Binance → Consumidor:** recibe los eventos en tiempo real por WebSocket.
- **Consumidor → mongos:** cada evento se inserta con `w: "majority"`, por lo que solo se confirma cuando la mayoría de las réplicas del shard lo tienen.
- **mongos:** enruta cada documento al shard correspondiente según la shard key (`{s, a}` para `trades`, `{s, ingested_at}` para `book`).
- **Shards:** cada shard es un replica set de 3 nodos; si cae el primario, se elige uno nuevo automáticamente.
- **Exportación:** `analytics/export_to_hdfs.sh` extrae `trades` y `book` con `mongoexport` a través de `mongos`, autenticándose con el usuario de solo lectura `analyst`.
- **Dashboard:** `dashboard/app.py` consulta `mongos` cada 2 segundos (las lecturas de datos usan el usuario `analyst`) para mostrar el estado del clúster, el caudal y la latencia en vivo.
- **Hadoop + Hive:** los datos se exportan a HDFS y se procesan con jobs de Hive para limpieza, enriquecimiento y transformación (ver detalle complementario en [`architecture.md`](architecture.md)).

### ¿Por qué MongoDB?

Seleccionamos MongoDB como base de datos de ingesta por tres razones:

- **Formato nativo:** Binance emite sus eventos en JSON y MongoDB los almacena como documentos BSON sin necesidad de transformarlos antes de insertarlos.
- **Escritura rápida:** el stream combinado produce decenas a cientos de eventos por segundo; MongoDB está optimizado para inserciones de alto volumen.
- **Distribución integrada:** ofrece replicación (replica sets) y particionamiento horizontal (sharding) de forma nativa, lo que permite cumplir con los requisitos de alta disponibilidad y escalabilidad.

### Topología del clúster

El clúster se despliega con Docker Compose (infrastructure/docker-compose.yml) y está compuesto por 10 contenedores:

| Componente | Contenedores | Función |
| :--- | :--- | :--- |
| Config servers (`cfgRS`) | `cfg1`, `cfg2`, `cfg3` | Almacenan los metadatos del clúster: qué datos viven en qué shard. |
| Shard 1 (`shard1RS`) | `s1a`, `s1b`, `s1c` | Replica set de 3 nodos (1 primario + 2 secundarios) que almacena una parte de los datos. |
| Shard 2 (`shard2RS`) | `s2a`, `s2b`, `s2c` | Replica set de 3 nodos que almacena la otra parte de los datos. |
| Router (`mongos`) | `mongos` | Punto de entrada único (`localhost:27017`). Recibe las operaciones y las dirige al shard correspondiente. |

La configuración inicial (creación de replica sets, registro de shards, particionamiento de colecciones y creación de usuarios) se automatiza con el script `infrastructure/init-cluster.sh`.

### Colecciones y shard keys

Los eventos se almacenan en la base de datos `binance`, separados por tipo de stream:

| Colección | Stream | Shard key | Justificación |
| :--- | :--- | :--- | :--- |
| `trades` | `aggTrade` | `{ s: 1, a: 1 }` (única) | Agrupa los trades por activo. El Aggregate Trade ID (`a`) es único por par y crece con el tiempo, por lo que la clave tiene alta cardinalidad y, al declararse única, impide almacenar el mismo trade dos veces (por ejemplo, tras una reconexión del consumidor). |
| `book` | `bookTicker` | `{ s: 1, ingested_at: 1 }` | `bookTicker` no incluye marca de tiempo propia, por lo que se usa la hora de recepción (`ingested_at`) que agrega el consumidor. |

Adicionalmente, se crea el índice `{ s: 1, T: -1 }` sobre `trades` para consultar con baja latencia los trades más recientes de cada par.

### Justificación de Arquitectura (Teorema CAP)

En un sistema distribuido, ante una partición de red solo es posible garantizar dos de tres propiedades: Consistencia (C), Disponibilidad (A) y Tolerancia a particiones (P). La tolerancia a particiones es obligatoria en cualquier sistema distribuido, por lo que la decisión real es entre consistencia y disponibilidad.

Nuestra arquitectura prioriza CP (Consistencia + Tolerancia a particiones).

Comportamiento: en MongoDB, cada replica set tiene un único nodo primario que acepta escrituras. Si el primario cae o queda aislado, el replica set deja de aceptar escrituras durante unos segundos mientras los nodos restantes eligen un nuevo primario. Durante ese intervalo el sistema sacrifica disponibilidad, pero nunca acepta escrituras contradictorias.
Justificación: el objetivo del proyecto es medir la calidad del volumen negociado y detectar patrones anómalos. Si el sistema aceptara trades duplicados, perdidos o en conflicto, el propio análisis quedaría contaminado: un trade duplicado podría parecer exactamente el tipo de actividad artificial que buscamos detectar. Por ello, la integridad de los datos es más importante que la disponibilidad absoluta.
Costo aceptado: durante una elección de primario (unos segundos), las escrituras se pausan. Este riesgo se mitiga con w: "majority" y con mecanismos de reconexión en el consumidor, y los huecos pueden auditarse con los identificadores secuenciales a (aggTrade) y u (bookTicker).

### Control de Accesos

El acceso al clúster está restringido en dos niveles:

1. Autenticación interna entre nodos. Todos los nodos del clúster comparten un keyfile (infrastructure/mongo-keyfile) que funciona como contraseña interna. Un nodo que no tenga este archivo no puede unirse al clúster.

2. Autenticación de usuarios con control de accesos basado en roles (RBAC). Ningún cliente puede leer ni escribir sin usuario y contraseña. Se definieron tres usuarios siguiendo el principio de mínimo privilegio:

| Usuario | Rol | Permisos | Uso |
| :--- | :--- | :--- | :--- |
| `admin` | `root` | Control total del clúster | Configuración y mantenimiento. |
| `ingestor` | `insertOnly` (rol personalizado) | Solo insertar en la base `binance` | Utilizado por el consumidor. No puede leer, modificar ni borrar datos. |
| `analyst` | `read` sobre `binance` | Solo lectura | Utilizado para consultas y exportación hacia la capa analítica. No puede modificar datos. |

Separar los permisos de esta forma limita el daño ante un error o una credencial filtrada: si se compromete la contraseña del consumidor, no es posible leer ni borrar la información almacenada.

Las contraseñas se almacenan en un archivo `.env` y el keyfile se genera localmente; ambos están incluidos en `.gitignore` y nunca se suben al repositorio.

## Consumidor de Datos

### Exploración inicial del stream

Antes de construir el pipeline, el script `ingestion/explore_stream.py` se conecta al stream combinado durante 60 segundos y mide el caudal de eventos. Resultado obtenido: **8,309 eventos en 60 segundos (138.5 eventos/segundo)**, lo que confirma ampliamente el cumplimiento del mínimo de 1 evento por segundo (alcanzando hasta **446.3 eventos/segundo** en horario pico durante la prueba de carga de 31 minutos).

### Consumidor

El script `ingestion/consumer.py` implementa la ingesta hacia MongoDB:

1. Se conecta por WebSocket al endpoint multiplexado de Binance (aggTrade + bookTicker para los 5 pares).
2. Identifica el tipo de cada mensaje mediante el campo `stream` (por ejemplo, `btcusdt@aggTrade` o `btcusdt@bookTicker`).
3. Agrega a cada evento el campo `ingested_at` con la hora de recepción en UTC.
4. Inserta los eventos de `aggTrade` en la colección `trades` y los de `bookTicker` en la colección `book`, autenticándose como el usuario `ingestor` a través del router `mongos`.
## Cómo Ejecutar el Proyecto

**Requisitos:** Docker Desktop, Python 3.11+ y Git.

**Memoria para Docker** (Docker Desktop → *Settings* → *Resources* → *Memory*). Medido con los 16 contenedores encendidos y sin carga: **~2.7 GB**.

| Memoria asignada a Docker | Qué funciona |
| :--- | :--- |
| ~4 GB (mínimo; valor por defecto en una Mac de 8 GB) | Probado con 3.8 GB: arrancan los 16 contenedores y el dashboard. Con menos de 5.5 GB, `run_pipeline.sh` detiene MongoDB mientras corre Hive y lo vuelve a encender al terminar. |
| ≥ 6 GB (recomendado) | Todo funciona sin pausas. En la práctica requiere una computadora con 12 GB de RAM o más. |

**Windows:** todos los scripts `.sh` (pasos 4, 5, 7 y 10) se ejecutan en **Git Bash**, que viene con [Git for Windows](https://git-scm.com/download/win); no funcionan en PowerShell ni en CMD. Los comandos de Python (pasos 2, 6 y 11) funcionan en ambas terminales. Los scripts ya desactivan la conversión automática de rutas de Git Bash (`MSYS_NO_PATHCONV=1`), que de otro modo rompería comandos como `docker exec ... /tmp/archivo`. El dashboard busca Git Bash por su cuenta para sus botones de demo y pipeline.

| Paso | macOS / Linux | Windows (Git Bash) | Windows (PowerShell) |
| :--- | :--- | :--- | :--- |
| Activar el entorno virtual | `source .venv/bin/activate` | `source .venv/Scripts/activate` | `.venv\Scripts\Activate.ps1` |
| Ejecutar un script `.sh` | `./script.sh` | `./script.sh` | *(usar Git Bash)* |

1. Clonar el repositorio:
   ```bash
   git clone https://github.com/proyecto-bases-no-relacionales/proyecto-final.git
   cd proyecto-final
   ```
2. Crear entorno virtual e instalar las dependencias de Python:
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   ```
   *(En Windows usar `python` en lugar de `python3` y activar según la tabla de arriba.)*
3. Crear el archivo de contraseñas a partir de la plantilla y definir credenciales seguras:
   ```bash
   cp .env.example .env
   ```
4. Generar el keyfile compartido del clúster MongoDB:
   ```bash
   openssl rand -base64 756 > infrastructure/mongo-keyfile
   chmod 400 infrastructure/mongo-keyfile
   ```
5. Levantar e inicializar el clúster distribuido de MongoDB (10 contenedores). `init-cluster.sh` se ejecuta solo la primera vez y espera por sí mismo a que todos los nodos estén listos, así que puede correrse justo después de `docker compose up -d`:
   ```bash
   cd infrastructure
   docker compose up -d
   chmod +x init-cluster.sh test-access.sh
   ./init-cluster.sh
   cd ..
   ```
6. Iniciar la ingesta en tiempo real desde Binance Spot (dejar correr durante la ventana deseada y detener con `Ctrl + C`):
   ```bash
   python ingestion/consumer.py
   ```
   *(En macOS con Python instalado desde python.org sin certificados del sistema, anteponer `SSL_CERT_FILE="$(python -c 'import certifi; print(certifi.where())')"` al comando).*
7. (Opcional) Verificar el control de accesos RBAC en MongoDB:
   ```bash
   cd infrastructure && ./test-access.sh && cd ..
   ```
8. Levantar el clúster de almacenamiento distribuido Hadoop HDFS (NameNode + 2 DataNodes y red `pipeline_net`):
   ```bash
   docker compose -f hadoop/docker-compose.yml up -d
   ```
9. Construir y levantar la capa analítica Apache Hive 4.0.0 + PostgreSQL Metastore:
   ```bash
   docker compose -f analytics/docker-compose.hive.yml up -d --build
   ```
10. Ejecutar el pipeline analítico completo (exportación MongoDB → HDFS, tablas RAW y Parquet, consultas `Q1`–`Q7`, gráficas PNG, reporte de linaje y validación sintética de *wash trading*):
    ```bash
    chmod +x analytics/*.sh
    ./analytics/run_pipeline.sh --validate
    ```
    Para una verificación rápida en vivo de los 16 contenedores, RBAC, HDFS y consultas sobre Hive:
    ```bash
    ./analytics/demo_exam.sh
    ```
11. (Opcional) Abrir la interfaz gráfica web en vivo (`http://localhost:8050`) para visualizar en tiempo real los 16 nodos, roles `PRIMARY`/`SECONDARY`, caudal del stream, latencia `IXSCAN`, pruebas RBAC/failover y consultas `Q1`–`Q7`:
    ```bash
    python dashboard/app.py --open
    ```

Para detener todos los servicios conservando los volúmenes de datos:
```bash
docker compose -f analytics/docker-compose.hive.yml down
docker compose -f hadoop/docker-compose.yml down
docker compose -f infrastructure/docker-compose.yml down
```
*(Agregar `-v` únicamente si se desea eliminar todos los datos almacenados y reinicializar desde cero).*

## Optimización y validación de la capa de ingesta

### Reconexión automática del WebSocket

Se implementó un mecanismo de reconexión automática en `ingestion/consumer.py` para gestionar posibles interrupciones de la conexión con Binance.

El consumidor utiliza un esquema de *exponential backoff*, comenzando con un tiempo de espera de 5 segundos entre intentos de reconexión y aumentando progresivamente hasta un máximo de 60 segundos.

**Fragmento del código implementado:**

```python
retry_delay = 5

# Dentro del ciclo de conexión
async with websockets.connect(
    URL,
    ping_interval=20,
    ping_timeout=20
) as ws:
    print("Connected to Binance. Saving batches...")
    retry_delay = 5

# Manejo de desconexiones
except (
    websockets.exceptions.ConnectionClosed,
    OSError,
    TimeoutError
) as e:

    disconnects += 1
    print(f"WebSocket disconnected: {e}")

    if buffers["trades"] or buffers["book"]:
        await flush_buffers()

    write_metrics()
    last_metrics = time.monotonic()

    print(f"Reconnecting in {retry_delay} seconds...")

    await asyncio.sleep(retry_delay)
    retry_delay = min(retry_delay * 2, 60)
```

Este mecanismo evita que el programa termine inmediatamente ante una desconexión de red y permite restablecer la recepción de eventos sin intervención manual.

Antes de intentar reconectarse, el consumidor procura guardar los documentos que permanecen en los buffers. Sin embargo, una interrupción del WebSocket puede ocasionar que se omitan eventos emitidos mientras la conexión estuvo inactiva, por lo que la reconexión automática no garantiza por sí sola la recuperación de todos los mensajes.

### Optimización de escrituras mediante batches

Se implementó un sistema de inserción por lotes (*batch insertion*) para reducir el número de operaciones individuales realizadas contra MongoDB.

Los eventos recibidos se clasifican en dos buffers independientes, correspondientes a las colecciones `trades` y `book`.

Se establecieron dos condiciones para ejecutar una inserción:

- Acumular 100 documentos en cualquiera de los buffers.
- Alcanzar un intervalo de 1 segundo desde el último vaciado.

**Fragmentos del código implementado:**

```python
BATCH_SIZE = 100
FLUSH_INTERVAL = 1.0

buffers = {
    "trades": [],
    "book": []
}
```

```python
should_flush = (
    len(buffers["trades"]) >= BATCH_SIZE
    or len(buffers["book"]) >= BATCH_SIZE
    or time.monotonic() - last_flush
    >= FLUSH_INTERVAL
)

if should_flush:
    await flush_buffers()
```

La inserción de los documentos se realiza utilizando `insert_many()` con la opción `ordered=False`:

```python
result = collection.insert_many(
    documents,
    ordered=False
)
```

La combinación de ambos criterios permite procesar rápidamente los periodos de alta actividad, mientras que el límite temporal evita mantener los documentos esperando indefinidamente durante periodos de menor actividad.

Las inserciones se realizan utilizando `insert_many()` con `ordered=False`, permitiendo que MongoDB continúe procesando los documentos válidos de un lote cuando encuentra errores individuales por duplicidad.

### Prevención de duplicados e índices únicos

Para proteger la integridad de los datos se creó un índice único compuesto en la colección `trades`, utilizando los campos `s` y `a`.

El campo `s` representa el símbolo de la criptomoneda, mientras que `a` corresponde al identificador de la operación agregada de Binance.

La combinación de ambos campos permite identificar de forma única una operación dentro de su mercado correspondiente.

**Índice creado en MongoDB:**

```javascript
db.getSiblingDB("binance").trades.createIndex(
    { s: 1, a: 1 },
    { unique: true }
)
```

Se comprobó su funcionamiento mediante una inserción de prueba: MongoDB aceptó el primer documento y rechazó un segundo documento con la misma combinación de valores, generando el error `E11000 duplicate key`.

Adicionalmente, el consumidor incorpora manejo de este error para contabilizar los duplicados rechazados sin interrumpir innecesariamente la inserción de otros documentos válidos.

**Fragmento del código implementado:**

```python
except BulkWriteError as e:
    details = e.details or {}
    errors = details.get("writeErrors", [])
    write_concern_errors = details.get("writeConcernErrors", [])

    if (
        write_concern_errors
        or not errors
        or any(error.get("code") != 11000 for error in errors)
    ):
        raise

    inserted = details.get("nInserted", 0)
    duplicates = len(errors)

    return inserted, duplicates
```

Este mecanismo permite distinguir los documentos insertados correctamente de aquellos rechazados por duplicidad, evitando que los registros repetidos alteren los análisis posteriores.

### Optimización de consultas puntuales

Para mejorar el rendimiento de las consultas sobre los eventos almacenados, se creó un índice compuesto en la colección `trades`:

```javascript
db.getSiblingDB("binance").trades.createIndex(
    { s: 1, T: -1 }
)
```

Este índice permite recuperar eficientemente las operaciones más recientes de una criptomoneda, utilizando el símbolo y la marca temporal de la operación.

Se evaluó su funcionamiento mediante la siguiente consulta:

```javascript
db.getSiblingDB("binance").trades.find(
    { s: "BTCUSDT" }
)
.sort({ T: -1 })
.limit(1)
.explain("executionStats")
```

Los resultados fueron:

| Indicador | Resultado |
|---|---|
| Índice utilizado | `s_1_T_-1` |
| Tipo de acceso | `IXSCAN` |
| Claves examinadas | 1 |
| Documentos examinados | 1 |
| Documentos devueltos | 1 |

La utilización de `IXSCAN` confirmó que MongoDB pudo localizar el documento mediante el índice, sin recorrer toda la colección.

Esta optimización contribuye a que MongoDB funcione como fuente de verdad operativa, permitiendo realizar consultas puntuales eficientes sobre los datos almacenados.

### Confirmación de escrituras y manejo de errores

Para mejorar la confiabilidad del almacenamiento se configuró MongoDB con `writeConcern: majority`.

**Fragmento del código implementado:**

```python
client = MongoClient(MONGO_URI, w="majority")
db = client["binance"]

trades = db["trades"]
book = db["book"]
```

Esta configuración solicita que las escrituras sean confirmadas por una mayoría de los miembros con datos del replica set correspondiente antes de considerarlas exitosas.

En la infraestructura utilizada, cada shard cuenta con tres nodos, lo que permite mantener una mayoría de dos miembros ante la caída de un nodo individual.

Asimismo, el consumidor incorpora manejo de errores para evitar descartar silenciosamente los documentos pendientes cuando una operación de escritura falla.

```python
except PyMongoError as e:
    print(f"MongoDB error in {name}: {e}")
    print("Pending batch was not cleared.")
    raise
```

Estas medidas reducen el riesgo de pérdida de escrituras confirmadas y permiten identificar errores durante la ingesta, aunque no garantizan la recuperación ante cualquier tipo de fallo.

### Registro automático de métricas

Se incorporó un sistema de monitoreo que genera automáticamente archivos CSV durante cada ejecución del consumidor.

Las métricas se registran aproximadamente cada 10 segundos e incluyen los mensajes recibidos, documentos guardados, duplicados, documentos pendientes y desconexiones del WebSocket.

**Fragmento del código implementado:**

```python
METRICS_INTERVAL = 10.0

METRICS_DIR = Path(__file__).resolve().parent / "metrics"
METRICS_DIR.mkdir(parents=True, exist_ok=True)

RUN_ID = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
METRICS_FILE = METRICS_DIR / f"ingestion_metrics_{RUN_ID}.csv"
```

```python
def write_metrics():
    pending = sum(len(batch) for batch in buffers.values())

    with open(
        METRICS_FILE,
        "a",
        newline="",
        encoding="utf-8"
    ) as file:
        writer = csv.writer(file)
        writer.writerow([
            datetime.now(timezone.utc).isoformat(),
            round(time.monotonic() - start_time, 2),
            received,
            saved,
            duplicates,
            pending,
            disconnects
        ])
```

Los registros contienen los siguientes indicadores:

| Métrica | Descripción |
|---|---|
| `timestamp_utc` | Fecha y hora de la medición |
| `elapsed_seconds` | Tiempo transcurrido desde el inicio |
| `received` | Total de mensajes recibidos |
| `saved` | Total de documentos insertados |
| `duplicates` | Documentos rechazados por duplicidad |
| `pending` | Documentos pendientes en los buffers |
| `disconnects` | Desconexiones detectadas del WebSocket |

Estos registros permiten analizar el rendimiento del consumidor, verificar la consistencia de sus contadores y documentar su comportamiento durante pruebas de carga y recuperación ante fallos.

### Prueba de carga

Con el objetivo de evaluar la capacidad de la infraestructura para sostener un flujo continuo de eventos, se realizó una prueba de carga utilizando datos reales de Binance.

Durante la prueba, el consumidor permaneció conectado durante aproximadamente 31 minutos, registrando continuamente los mensajes recibidos y los documentos guardados en MongoDB.

**Resultados de la prueba:**

| Métrica | Resultado |
|---|---:|
| Duración | 31.12 minutos |
| Mensajes recibidos | 833,419 |
| Documentos guardados | 833,419 |
| Duplicados | 0 |
| Documentos pendientes al finalizar | 0 |
| Desconexiones registradas | 0 |
| Rendimiento promedio | 446.3 eventos/segundo |

Se verificó que, al finalizar la ejecución, todos los mensajes contabilizados como recibidos también habían sido contabilizados como guardados.

La relación utilizada para verificar la consistencia fue:

**Mensajes recibidos = Documentos guardados + Duplicados + Documentos pendientes**

En esta prueba:

**833,419 = 833,419 + 0 + 0**

Adicionalmente, se revisó la continuidad de los identificadores de operaciones agregadas de Binance para los cinco símbolos, utilizando consultas con funciones de ventana en MongoDB.

**Fragmento de la consulta utilizada:**

```javascript
{
    $setWindowFields: {
        partitionBy: "$s",
        sortBy: { a: 1 },
        output: {
            previousId: {
                $shift: {
                    output: "$a",
                    by: -1
                }
            }
        }
    }
}
```

La consulta permite comparar los identificadores consecutivos de las operaciones agregadas dentro de cada símbolo y detectar posibles discontinuidades.

No se detectaron saltos internos en los identificadores almacenados durante el intervalo analizado.

Estos resultados muestran que, bajo las condiciones evaluadas, la infraestructura sostuvo el volumen de mensajes recibido sin pérdidas detectables en la contabilidad del consumidor ni discontinuidades internas en los identificadores analizados.

No obstante, estas verificaciones no constituyen una garantía absoluta de captura de todos los eventos emitidos por Binance ante cualquier tipo de interrupción.

### Prueba de resiliencia y failover

Para evaluar la alta disponibilidad del sistema se realizó una prueba de *failover* sobre el replica set `shard1RS`.

Inicialmente, el clúster presentaba la siguiente configuración:

| Nodo | Estado inicial |
|---|---|
| `s1a` | PRIMARY |
| `s1b` | SECONDARY |
| `s1c` | SECONDARY |

Mientras el consumidor continuaba recibiendo e insertando eventos, se detuvo manualmente el contenedor correspondiente al nodo primario:

```bash
docker stop infrastructure-s1a-1
```

MongoDB detectó la indisponibilidad del nodo y eligió automáticamente a `s1b` como nuevo PRIMARY, mientras que `s1c` permaneció como SECONDARY.

Para verificar el estado del replica set se utilizó:

```bash
docker exec infrastructure-s1b-1 mongosh --quiet --eval "rs.status().members.map(m => ({name:m.name, state:m.stateStr}))"
```

Posteriormente, se reinició el nodo original:

```bash
docker start infrastructure-s1a-1
```

Se verificó que `s1a` se reincorporó correctamente al replica set como SECONDARY.

La configuración final fue:

| Nodo | Estado final |
|---|---|
| `s1a` | SECONDARY |
| `s1b` | PRIMARY |
| `s1c` | SECONDARY |

Durante esta prueba se mantuvo activo el consumidor y se registraron las siguientes métricas:

| Métrica | Resultado |
|---|---:|
| Duración aproximada | 3 minutos y 31 segundos |
| Mensajes recibidos | 85,943 |
| Documentos guardados | 85,940 |
| Duplicados rechazados | 3 |
| Documentos pendientes al finalizar | 0 |
| Desconexiones de Binance | 0 |

La consistencia de los contadores se verificó mediante:

**85,943 = 85,940 + 3 + 0**

Adicionalmente, se analizaron los identificadores de los trades almacenados durante el intervalo de failover y no se detectaron saltos internos.

Para reproducir la prueba (con el consumidor corriendo en otra terminal):

```bash
./ingestion/prueba_failover.sh        # macOS / Linux / WSL
```
```powershell
.\ingestion\prueba_failover.ps1       # Windows PowerShell
```

Los resultados permiten concluir que el replica set recuperó su disponibilidad mediante la elección automática de un nuevo nodo primario y que el consumidor continuó registrando eventos durante la prueba.

Los tres documentos rechazados por duplicidad no representan necesariamente operaciones perdidas, sino inserciones que no se realizaron porque la combinación de identificadores ya existía en la colección.

### Evidencias

El código correspondiente a esta fase de optimización se encuentra disponible en el repositorio del proyecto, principalmente en `ingestion/consumer.py`, que contiene la implementación del consumidor WebSocket, inserción por lotes, reconexión automática, manejo de duplicados y registro de métricas. Además, `ingestion/prueba_continuidad.sh` (o `.ps1` en Windows) ejecuta las consultas para verificar la continuidad de los identificadores de operaciones agregadas de Binance, `ingestion/prueba_failover.sh` (o `.ps1` en Windows) permite reproducir la prueba de tolerancia a fallos mediante la interrupción y recuperación de un nodo del clúster y finalmente, `infrastructure/init-cluster.sh` configura los índices de las colecciones.

Para ejecutar el consumidor, una vez inicializada la infraestructura y configuradas las variables de entorno, se utiliza:

```bash
.venv/bin/python ingestion/consumer.py        # macOS / Linux
```
```powershell
.venv\Scripts\python ingestion\consumer.py     # Windows PowerShell
```

Y para verificar la continuidad de los identificadores tras una captura:

```bash
./ingestion/prueba_continuidad.sh             # macOS / Linux / WSL
```
```powershell
.\ingestion\prueba_continuidad.ps1            # Windows PowerShell
```
## Hadoop/HDFS — Almacenamiento distribuido

La capa de almacenamiento distribuido utiliza Apache Hadoop 3.4.3 con HDFS, desplegado mediante Docker Compose. Su propósito es almacenar las exportaciones de operaciones (`trades`) y cotizaciones (`book`) provenientes de MongoDB, para su posterior análisis con Hive.

### Arquitectura de HDFS

- **NameNode:** administra el sistema de archivos distribuido y sus metadatos.
- **Dos DataNodes:** almacenan los bloques de datos.
- **Factor de replicación:** 2, para mantener dos copias de cada bloque.
- **Red Docker:** `pipeline_net`, compartida con los componentes de análisis.
- **Persistencia:** volúmenes Docker para conservar los datos entre reinicios.

La configuración se encuentra en `hadoop/docker-compose.yml`, `hadoop/config/core-site.xml` y `hadoop/config/hdfs-site.xml`.

### Ejecución

Desde la raíz del repositorio:

```bash
docker compose -f hadoop/docker-compose.yml up -d
docker compose -f hadoop/docker-compose.yml ps
```

Interfaz web del NameNode: http://localhost:9870

### Directorios HDFS

```text
/proyecto/trades
/proyecto/book
```

Se pueden consultar con:

```bash
docker exec proyecto-hdfs-namenode hdfs dfs -ls /proyecto
```

### Pruebas realizadas

Se verificó que el NameNode y ambos DataNodes estuvieran activos, que HDFS permitiera crear directorios, escribir, leer y eliminar archivos y que el chequeo `hdfs fsck` reportara estado `HEALTHY` con factor de replicación 2. También se comprobó la resolución DNS del servicio `namenode` desde la red Docker `pipeline_net`.

### Integración con MongoDB y Hive

El flujo previsto es:

```text
MongoDB (binance.trades / binance.book)
    → mongoexport (JSON Lines)
    → HDFS (/proyecto/trades / /proyecto/book)
    → Hive (tablas externas y consultas analíticas)
```

La infraestructura HDFS, la exportación automatizada desde MongoDB (`analytics/export_to_hdfs.sh`) y la integración analítica con Apache Hive están completadas y verificadas de extremo a extremo, como se documenta en las secciones siguientes.

Para instrucciones y detalles adicionales, consultar [`hadoop/README.md`](hadoop/README.md).

## Hive e Integración de Datos — Capa Analítica

La capa analítica utiliza Apache Hive 4.0.0 respaldado por PostgreSQL 15 como Metastore, desplegado mediante Docker Compose. Su función es conectar la capa transaccional NoSQL (MongoDB) con el sistema de archivos distribuido (HDFS), estructurar y enriquecer los datos mediante tablas externas y procesar consultas analíticas complejas para la detección de señales de *wash trading* y evaluación de calidad de volumen.

### Arquitectura de Hive y Metastore

- **Imagen personalizada con JDBC (`analytics/Dockerfile.hive`):** extiende `apache/hive:4.0.0` incorporando el driver JDBC oficial de PostgreSQL (`postgresql-42.7.4.jar`) en `/opt/hive/lib/`.
- **Configuración XML (`analytics/conf/`):** incluye `core-site.xml`, `hdfs-site.xml`, `hive-site.xml` y `tez-site.xml` para conectar Hive directamente con el NameNode de HDFS (`hdfs://namenode:9000`), la base del Metastore en PostgreSQL y Apache Tez en modo local (sin requerir YARN).
- **Hive Metastore DB:** contenedor PostgreSQL 15 (`proyecto-hive-metastore-db`, alias de red `hive-metastore-db`) con *healthcheck* que almacena de manera persistente el catálogo de esquemas, columnas y ubicaciones en HDFS.
- **Hive Metastore Service:** servicio (`proyecto-hive-metastore`, alias `hive-metastore`) que inicializa o actualiza el esquema con `schematool` y atiende peticiones Thrift en el puerto `9083`.
- **HiveServer2:** motor de consultas (`proyecto-hive-server2`, alias `hive-server2`) en el puerto JDBC `10000` (e interfaz web en `10002`) conectado al Metastore y listo para consultas vía Beeline.
- **Red Docker y persistencia:** conectado a la red externa `pipeline_net` (compartida con Hadoop) y respaldado por los volúmenes `hive_metastore_db` y `hive_warehouse`.

La orquestación completa de este módulo se encuentra en `analytics/docker-compose.hive.yml`.

### Despliegue de la Infraestructura Hive

El arranque de los servicios analíticos se gestiona con Docker Compose a partir de `analytics/docker-compose.hive.yml` (construyendo la imagen con el driver de PostgreSQL) una vez que el clúster HDFS y la red `pipeline_net` están activos. Los *healthchecks* garantizan el orden de arranque: primero PostgreSQL, después Hive Metastore y finalmente HiveServer2.

### Integración y Carga de Datos: MongoDB → HDFS

El pipeline de transferencia y carga está automatizado mediante el script `analytics/export_to_hdfs.sh`, que ejecuta el flujo en dos fases:

1. **Extracción desde MongoDB:**  
   Utiliza `mongoexport` (local o directamente desde el contenedor oficial `mongos` de `mongo:7`) autenticado con el usuario de solo lectura `analyst` (principio de mínimo privilegio) para extraer `binance.trades` y `binance.book` en formato JSON Lines.
2. **Carga en el clúster HDFS:**  
   Transfiere las exportaciones y el dataset estático `analytics/data/token_metadata.csv` al contenedor NameNode (`proyecto-hdfs-namenode`) y los coloca en `/proyecto/trades/`, `/proyecto/book/` y `/proyecto/static/`.

### Tablas en Hive, Enriquecimiento y Modelado Analítico

El procesamiento analítico se organiza en tres scripts SQL dentro de `analytics/`:

#### 1. Tablas RAW y Dataset Estático (`analytics/01_create_raw_tables.sql`)
Crea la base de datos `binance_analytics` y define tablas externas sin duplicar almacenamiento físico en HDFS:
- `raw_trades` (`/proyecto/trades`) y `raw_book` (`/proyecto/book`): leen cada línea JSON cruda como texto (`TEXTFILE`).
- `static_token_metadata` (`/proyecto/static`): carga metadatos públicos de los 5 pares (`BTCUSDT`, `ETHUSDT`, `BNBUSDT`, `SOLUSDT`, `XRPUSDT`) con activo base, red, categoría de proyecto, tier de capitalización, `tick_size` y `step_size`.

#### 2. Limpieza, Enriquecimiento y Transformación (`analytics/02_clean_and_transform.sql`)
- **`clean_trades`:** parsea cada registro JSON en una sola pasada con `json_tuple`, castea precios y cantidades a `DECIMAL(24, 8)`, convierte de forma segura el indicador booleano `is_buyer_maker`, calcula la latencia del exchange (`event_time_ms - trade_time_ms`) y elimina duplicados agrupando por símbolo y `agg_trade_id` (`GROUP BY symbol, agg_trade_id`).
- **`clean_book`:** valida precios de compra/venta y calcula `spread`, `mid_price`, `spread_bps` (en puntos base) y la ventana de minuto correspondiente.
- **`enriched_trades`:** realiza un `LEFT JOIN` entre `clean_trades` y `static_token_metadata`, incorporando el valor nocional en USDT (`price * qty`) y el contexto de negocio de cada activo.
- **`features_1min`:** modela los datos a granularidad de un minuto por activo cruzando métricas de trades con el libro de órdenes (`clean_book`):
  - `trade_count`, `open_price`, `close_price`, `avg_price`, `price_change` y `price_change_pct`.
  - `volume_qty` y `volume_usdt`.
  - `pct_aggressive_buyers`: proporción de órdenes donde el comprador tomó liquidez (`is_buyer_maker = false`).
  - `pct_repeated_size`: proporción de operaciones con exactamente el mismo tamaño dentro del mismo minuto, patrón típico de bots y *wash trading*.
  - `avg_spread`, `avg_spread_bps` y `spread_change` (variación respecto al minuto previo mediante `LAG`).
  - `anomaly_score` (escala 0 a 4): suma alertas por alta frecuencia de trades, alta repetición de tamaños, balance artificial cercano a 50/50 entre compra y venta agresiva, y alto volumen con cambio de precio casi nulo.

#### 3. Consultas Analíticas Complejas y Linaje (`analytics/03_analytical_queries.sql`)
Incluye 7 consultas analíticas listas para ejecución: top minutos más sospechosos por activo (`Q1`), tamaños de operación más repetidos (`Q2`), ventanas de alto volumen con impacto de precio casi nulo (`Q3`), tendencia horaria de anomalías (`Q4`), ranking de calidad de volumen por activo y categoría (`Q5`), relación entre spread y anomalías (`Q6`) y una consulta de linaje de extremo a extremo (`Q7`) que rastrea un mismo evento desde `raw_trades` hasta `clean_trades`, `enriched_trades` y `features_1min`.

### Verificación, Ejecución Analítica y Gráficas

Todo el flujo analítico puede ejecutarse con un único orquestador (`analytics/run_pipeline.sh`), que valida la disponibilidad de MongoDB, NameNode y HiveServer2 antes de encadenar la exportación a HDFS (`analytics/export_to_hdfs.sh`), la creación de tablas RAW y capas Parquet (`analytics/verify_hive.sh`), las consultas `Q1`–`Q7` con generación de gráficas (`analytics/run_analysis.sh` y `analytics/generate_charts.py`) y la validación sintética de *wash trading* (`analytics/04_validate_wash_trading.sql`). Las capas limpias y analíticas (`clean_trades`, `clean_book`, `enriched_trades` y `features_1min`) se almacenan en formato columnar **Parquet comprimido con Snappy**, siguiendo una arquitectura Medallion (*Bronze → Silver → Gold*).

![Arquitectura Medallion y Detección de Wash Trading](docs/images/medallion_anomaly_flow.png)

Para la guía detallada de comandos y el estado consolidado del proyecto, consultar [`analytics/README.md`](analytics/README.md) y [`docs/project_context.md`](docs/project_context.md).

## Análisis de Resultados, Hallazgos y Trazabilidad del Dato

La ejecución integral del pipeline sobre la captura extendida de datos reales en vivo desde Binance Spot (**3,695,159 operaciones agregadas** en `clean_trades`, **45,514,177 actualizaciones del libro de órdenes** en `clean_book` —**49,209,336 eventos** en total— recolectados entre el `2026-12-13 23:35` y el `2026-12-16 06:20 UTC`, abarcando **1,698 minutos distintos** / **8,488 ventanas minuto-activo** en **23 horas UTC del día**, más 5 activos en `static_token_metadata`) permitió evaluar la calidad de volumen (**3,117.15 millones de USDT** analizados), la microestructura del spread y la presencia de patrones repetitivos en los cinco pares seleccionados.

### Ranking de Calidad de Volumen y Microestructura (`Q5` y `Q6`)

| Activo | Nombre | Categoría | Minutos | Trades | Volumen (USDT) | % Tamaños Repetidos | Spread Prom. (bps) | % Min. Sospechosos | Índice de Calidad (0–100) |
| :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `XRPUSDT` | XRP | Payments / Layer 1 | 1,697 | 125,015 | 110,938,607.95 | 27.00% | 1.3343 | 12.91% | 57.38 |
| `SOLUSDT` | Solana | Layer 1 - Smart Contracts | 1,698 | 186,304 | 242,814,672.62 | 28.71% | 1.7938 | 15.02% | 55.02 |
| `BNBUSDT` | BNB | Exchange / Layer 1 | 1,698 | 318,047 | 90,708,072.56 | 60.76% | 0.2790 | 34.33% | 40.55 |
| `ETHUSDT` | Ethereum | Layer 1 - Smart Contracts | 1,697 | 1,008,887 | 621,440,147.19 | 62.50% | 0.0902 | 32.53% | 40.42 |
| `BTCUSDT` | Bitcoin | Layer 1 - Store of Value | 1,698 | 2,056,906 | 2,051,247,295.11 | 77.43% | 0.0172 | 35.51% | 39.52 |

![Calidad de volumen y repetición de tamaños por activo](docs/charts/volume_quality_by_asset.png)

### Ventanas Críticas, Lotes Repetidos e Impacto Nulo en Precio (`Q1`, `Q2` y `Q3`)

La consulta `Q1` identificó la ventana de minuto más sospechosa de cada par, alcanzando la alerta máxima (**`4/4`**) en **los cinco activos** cuando confluyeron alta frecuencia transaccional, repetición elevada de tamaños, proporción cercana a 50/50 entre compradores y vendedores agresivos y variación porcentual de precio casi nula:

| Activo | Ventana Crítica (UTC) | Trades | Volumen (USDT) | Cambio de Precio (%) | % Comprador Agresivo | % Tamaño Repetido | Anomaly Score |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `BTCUSDT` | `2026-12-14 00:00:00` | 1,716 | 1,208,237.34 | -0.00989% | 49.71% | 82.58% | **4 / 4** |
| `ETHUSDT` | `2026-12-15 14:45:00` | 1,302 | 545,372.77 | -0.00216% | 50.69% | 78.03% | **4 / 4** |
| `SOLUSDT` | `2026-12-15 13:59:00` | 164 | 1,016,363.88 | 0.00000% | 54.27% | 50.00% | **4 / 4** |
| `BNBUSDT` | `2026-12-15 08:49:00` | 398 | 86,212.06 | -0.00236% | 52.76% | 76.88% | **4 / 4** |
| `XRPUSDT` | `2026-12-15 15:06:00` | 159 | 216,403.08 | 0.00000% | 52.83% | 33.96% | **4 / 4** |

De forma complementaria, la consulta `Q2` aisló las huellas exactas de fragmentación algorítmica (*order slicing*) con mayor número de ejecuciones idénticas, mientras que `Q3` detectó episodios en el Top 20 donde el volumen por minuto superó entre **2.65x y 15.95x** el promedio histórico del propio activo con variación de precio inferior o igual a `0.01%`:

| Consulta | Activo | Hallazgo Cuantitativo Principal | Volumen Asociado (USDT) | Señal Microestructural |
| :--- | :--- | :--- | ---: | :--- |
| **`Q2` (Lote repetido #1)** | `BTCUSDT` | Lote exacto `0.00012000 BTC` ejecutado **264,775 veces** (`0.00030000 BTC` **133,497 veces**) | 1,449,156.47 (y 1,827,082.56) | Micro-órdenes algorítmicas de precisión fija |
| **`Q2` (Lote repetido #1)** | `ETHUSDT` | Lote exacto `0.00400000 ETH` ejecutado **45,644 veces** (`0.00370000 ETH` **41,492 veces**) | 256,912.73 (y 213,191.18) | Cotización automatizada continua en libro |
| **`Q2` (Otros pares)** | `BNB` / `SOL` / `XRP` | `0.012 BNB` (**26,244** veces), `0.1 SOL` (**4,770** veces) y `7.4 XRP` (**3,613** veces) | 136,791.03 / 26,422.58 / 19,986.05 | Menor recurrencia absoluta frente a BTC y ETH |
| **`Q3` (Volumen sin ΔP)** | `BTCUSDT` | Minuto `2026-12-14 00:59 UTC`: **15.95x** su volumen promedio (3,278 trades) con cambio de **+0.00166%** | 19,270,635.94 | Absorción masiva de liquidez (`score = 4/4`) |
| **`Q3` (Volumen sin ΔP)** | `ETHUSDT` | Minuto `2026-12-15 15:23 UTC`: **14.87x** su volumen promedio (1,416 trades) con cambio de **-0.00505%** | 5,446,850.80 | Alto flujo con impacto mínimo (`score = 4/4`) |
| **`Q3` (Volumen sin ΔP)** | `SOLUSDT` | Minuto `2026-12-15 13:59 UTC`: **7.11x** su volumen promedio (164 trades) con cambio de **0.00000%** | 1,016,363.88 | Cruce de alto volumen con precio estático (`score = 4/4`) |

![Lotes exactos más repetidos y alto volumen sin impacto en precio](docs/charts/repeated_sizes_and_zero_impact.png)

![Actividad sospechosa y anomaly score promedio por hora UTC](docs/charts/hourly_anomaly_trend.png)

![Spread promedio en bps frente a anomaly score por activo](docs/charts/spread_vs_anomaly.png)

### Hallazgos Clave e Impacto en el Proyecto

1. **Concentración de actividad algorítmica repetitiva y micro-lotes idénticos (`Q2` y `Q5`):**  
   `BTCUSDT` y `ETHUSDT` concentraron el **85.74%** del volumen total en USDT (**2,672.69 millones** de 3,117.15 millones de USDT) y las mayores tasas de tamaños de orden repetidos dentro de un mismo minuto (**77.43%** en Bitcoin y **62.50%** en Ethereum, seguidos de **60.76%** en BNB), encabezadas por lotes milimétricos como `0.00012 BTC` (**264,775** repeticiones) y `0.004 ETH` (**45,644** repeticiones). En contraste, `XRPUSDT` y `SOLUSDT` registraron la menor proporción de tamaños repetidos (**27.00%** y **28.71%**) y lideraron el índice de calidad de volumen (**57.38** y **55.02**).  
   **Impacto:** Permite distinguir entre liquidez minorista/diversificada y flujos dominados por ejecución automatizada con lotes fijos (*market makers* / bots algorítmicos), evitando evaluar la salud de un mercado únicamente por su volumen bruto.

2. **Aislamiento de ventanas críticas (`Q1`), absorción sin desplazamiento de precio (`Q3`) y patrón horario (`Q4`):**  
   Al extender el análisis a **23 horas UTC distintas** (`8,488` ventanas minuto-activo), se detectaron **2,212 ventanas con alerta alta (`anomaly_score >= 3`)** —el **26.06%** del total—, destacando las horas `06:00 UTC` (183 alertas, 286.70M USDT), `02:00 UTC` (150 alertas) y `01:00 UTC` (145 alertas), así como `14:00 UTC` con el promedio de anomalía más alto (`2.32`). Entre los episodios extremos sobresalen `BTCUSDT` el `2026-12-14 00:59 UTC` (**19.27M USDT**, **15.95x** su media con `+0.00166%` de variación) y `SOLUSDT` el `2026-12-15 13:59 UTC` (**7.11x** su media con `0.00000%` de cambio, `score = 4/4`).  
   **Impacto:** Demuestra cómo la capa OLAP comprime más de **49.2 millones de eventos crudos** en una lista priorizada de minutos auditables donde existe volumen extraordinario sin descubrimiento real de precios, señal clásica para vigilancia de *wash trading* o cruces preacordados.

3. **Relación inversa entre capitalización/liquidez y spread del libro de órdenes (`Q6`):**  
   Al cruzar `clean_trades` con `clean_book` y los metadatos enriquecidos (`market_cap_tier`), los activos *Mega Cap* (`BTCUSDT` con **0.0172 bps** y `ETHUSDT` con **0.0902 bps**) mostraron spreads hasta **104 veces** más estrechos que los activos *Large Cap* (`XRPUSDT` con **1.3343 bps** y `SOLUSDT` con **1.7938 bps**).  
   **Impacto:** Confirma el valor de combinar el stream de libro de órdenes (`bookTicker`) con el dataset estático para contextualizar por qué ciertos pares permiten ejecutar millones de USDT con fricción mínima, diferenciando profundidad genuina del libro frente a rigidez artificial de precios.

4. **Validación controlada del detector con *wash trading* sintético (`04_validate_wash_trading.sql`):**  
   Para comprobar que el índice compuesto reacciona de forma determinística ante manipulación, se evaluó en modo solo lectura un escenario sintético de *wash trading* (24 operaciones en un minuto con tamaño idéntico, precio congelado con 0.0000% de cambio y balance 50/50 entre compra y venta agresiva) frente a un escenario orgánico normal (5 operaciones con tamaños y precios crecientes). El modelo asignó **`4/4 (PASS)`** al escenario manipulado y **`0/4 (PASS)`** al orgánico.

### Trazabilidad y Evolución del Dato (Data Lineage)

Para evidenciar el ciclo de vida completo de un evento real (`ETHUSDT`, `agg_trade_id = 2151098804`) desde su ingesta cruda hasta la capa de inteligencia analítica, la consulta `Q7` rastrea el mismo registro a través de las cuatro capas (reporte completo en [`docs/data_lineage.md`](docs/data_lineage.md)):

| Capa | Tabla / Origen | Representación del Evento Real |
| :--- | :--- | :--- |
| **1. Raw (Bronze)** | MongoDB → HDFS (`raw_trades`, `TEXTFILE`) | Documento JSON crudo con `s="ETHUSDT"`, `a=2151098804`, `p="1405.28000000"`, `q="0.01860000"`, `T=1797401336953`, `m=true` e `ingested_at="2026-12-16T06:08:56.245Z"`. |
| **2. Clean (Silver)** | `clean_trades` (`PARQUET SNAPPY`) | Tipos normalizados y deduplicados: precio `1405.28` (`DECIMAL(24,8)`), cantidad `0.0186`, marca temporal legible `2026-12-16 06:08:56` y `is_buyer_maker = true`. |
| **3. Enriched (Silver+)** | `enriched_trades` (`JOIN static_token_metadata`) | Contexto de negocio incorporado: activo `Ethereum`, categoría `Layer 1 - Smart Contracts` y valor nocional `26.1382 USDT`. |
| **4. Insight (Gold)** | `features_1min` (`PARQUET SNAPPY`) | Agregado en ventana `2026-12-16 06:08:00` con `trade_count = 382`, `pct_repeated_size = 52.88%` y diagnóstico compuesto **`anomaly_score = 4/4`**. |




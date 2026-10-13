# proyecto-final
Proyecto final de la materia de Bases de Datos No Relacionales en el periodo Otoño 2026.

## Integrantes del Equipo

| Nombre Completo | Clave Única | GitHub |
| :--- | :--- | :--- |
| Luis Fernando Reyes Altamirano | 214734 | [LuisRyes](https://github.com/LuisRyes) |
| Sofia Velazquez Velazquez | 222048 | [sofivelqz](https://github.com/sofivelqz) |
| Diego Haro Sandoval | 209688 | [DiegoHaroS](https://github.com/DiegoHaroS) |
| David Corzo Sánchez Ortiz | 217820 | [dacorzo](https://github.com/dacorzo) |

## Enlaces a las APIs y Documentación

- **Documentación Oficial de Binance Spot WebSockets:** [Binance WebSocket Streams Documentation](https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams)[cite: 2]
- **Especificación de Aggregate Trades (`aggTrade`):** [Binance aggTrade Streams](https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams#aggregate-trade-streams)[cite: 2]
- **Base WebSocket Endpoint:** `wss://stream.binance.com:9443/ws/<symbol>@aggTrade`
- **Endpoint Multiplexado (Stream Combinado):**  
  `wss://stream.binance.com:9443/stream?streams=btcusdt@aggTrade/ethusdt@aggTrade/bnbusdt@aggTrade/solusdt@aggTrade/xrpusdt@aggTrade`

## Estructura del Repositorio

```text
├── README.md
├── docs/             # Documentación adicional, diagramas y especificaciones
├── infrastructure/   # Scripts de despliegue, Docker Compose y configuraciones NoSQL (Etapa 2)
├── ingestion/        # Consumidor WebSocket y pipeline de ingesta a base de datos (Etapa 3)
└── analytics/        # Jobs de procesamiento distribuido, Spark y análisis OLAP (Etapa 4 y 5)
```

## Resumen del Stream de Datos

El stream seleccionado corresponde a los **Trades Agregados (`aggTrade`)** de Binance Spot, el exchange de activos digitales con mayor volumen de negociación global. Proporciona un flujo continuo y en tiempo real de transacciones de compra y venta ejecutadas en el mercado al contado.

Un trade agregado consolida automáticamente múltiples transacciones individuales ejecutadas por una misma orden tomadora (*taker*) al mismo nivel de precio y timestamp dentro del libro de órdenes, optimizando el ancho de banda y la fidelidad del flujo transaccional. La información capturada incluye precios de ejecución, volúmenes de mercado, marcas de tiempo en milisegundos, identificadores unívocos de trade y el rol del comprador (*maker* vs. *taker*)[cite: 2].

**Propósito del Proyecto:**  
El objetivo central es capturar e ingerir de manera concurrente el flujo transaccional de Bitcoin (`BTCUSDT`) junto con las principales altcoins (`ETHUSDT`, `SOLUSDT`, `BNBUSDT`, `XRPUSDT`)[cite: 1, 2]. A través de una arquitectura distribuida no relacional, se modelará el comportamiento del flujo de órdenes en alta frecuencia para cuantificar la transmisión de liquidez, la propagación de volatilidad y los rezagos temporales (*lead-lag effect*) de Bitcoin hacia el resto del mercado cripto.

### Cumplimiento de Criterios del Stream

- **Datos Reales:** Transacciones monetarias de mercado ejecutadas en vivo en Binance Spot[cite: 1].
- **Caudal Mínimo ($\ge 1$ evento/segundo):** Al consumir pares de alta liquidez en modo multiplexado, el flujo promedio supera decenas a cientos de eventos por segundo, cumpliendo el umbral mínimo exigido[cite: 1].
- **Atributos por Evento ($\ge 10$ atributos):** El payload oficial de `aggTrade` contiene exactamente 11 atributos distintos por evento[cite: 1, 2].

## Origen y Autoría

- **Entidad Responsable:** Binance Holdings Ltd. (plataforma global de intercambio de criptoactivos Binance.com)[cite: 2].
- **Mecanismo de Recolección y Generación:**  
  La información se origina directamente en el *Matching Engine* centralizado de Binance, alojado en sus centros de datos de ultra baja latencia. Este motor empareja órdenes de compra y venta (*limit* y *market orders*) en microsegundos dentro del libro de órdenes (*order book*).
- **Transmisión y Acceso Público:**  
  Una vez ejecutadas y consolidadas las transacciones individuales generadas por una misma orden tomadora (*taker*), el sistema serializa el evento y lo emite en tiempo real a través de WebSockets sobre TCP/TLS. Binance expone este flujo de forma pública, abierta y gratuita, permitiendo la ingesta continua de datos de mercado sin requerir llaves de autenticación (API Keys) para la escucha de eventos.

## Diccionario de Datos

El stream de transacciones agregadas (`aggTrade`) emite eventos en formato JSON con la siguiente estructura oficial[cite: 2]:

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

A continuación se detalla la definición técnica y el significado de cada uno de los 11 atributos:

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

## Clasificación de Variables

Los 11 atributos del stream `aggTrade` se clasifican según la naturaleza de los datos que representan:

| Clasificación | Atributos | Cantidad |
| :--- | :--- | :--- |
| Cuantitativas | `p` (Price), `q` (Quantity) | 2 |
| Cualitativas | `e` (Event Type), `s` (Symbol), `m` (Is Buyer Maker), `M` (Ignore) | 4 |
| Identificadores | `a` (Aggregate Trade ID), `f` (First Trade ID), `l` (Last Trade ID) | 3 |
| Temporales | `E` (Event Time), `T` (Trade Time) | 2 |
| Texto no estructurado | Ninguno | 0 |
| **Total** | | **11** |

Los atributos `a`, `f` y `l` son valores enteros, pero su función es identificar registros por lo que no se consideran atributos cuantitativos. Aunque `p` y `q` se transmiten como cadenas de texto, representan valores numéricos que pueden convertirse para hacer cálculos.

Los atributos `E` y `T` son timestamps Unix expresados en milisegundos, lo cual permite ordenarlos cronológicamente y calcular latencias internas del exchange ($E - T$).

El stream no contiene texto no estructurado, ya que todos sus atributos tienen un formato definido optimizado para baja latencia. Para las etapas analíticas y de enriquecimiento (Etapa 4), se contempla cruzar estos eventos con datasets estáticos de metadatos de tokens (capitalización de mercado, red y categoría de proyecto)[cite: 4].

## Consideraciones Éticas

### Datos sensibles

El stream `aggTrade` no contiene datos personales ni información de identificación personal (PII)[cite: 3]. Ninguno de sus 11 atributos identifica a una persona, cuenta o billetera: los campos `a`, `f` y `l` identifican operaciones internas del exchange y el campo `m` únicamente refleja la microestructura de la orden (maker vs. taker). Los datos provienen de un canal público de Binance que no requiere autenticación, por lo que no se accede a información privada ni financiera de usuarios específicos.

El único riesgo teórico radicaría en cruzar este flujo con datos externos desanonimizados; por ello, el enriquecimiento se limitará exclusivamente a datasets públicos de metadatos de tokens y pares de trading (por ejemplo, el endpoint público `exchangeInfo` de Binance y metadatos de capitalización de mercado), libres de PII[cite: 4]. Asimismo, el acceso a los datos almacenados en la infraestructura no relacional estará regulado mediante control de accesos basado en roles (RBAC)[cite: 3].

### Sesgos

- **Selección de Instrumentos:** Se capturarán únicamente los pares `BTCUSDT`, `ETHUSDT`, `BNBUSDT`, `SOLUSDT` y `XRPUSDT`, todos de alta liquidez[cite: 3]. Por lo tanto, los patrones identificados reflejan el comportamiento de criptoactivos consolidados y no generalizan hacia activos de baja capitalización o baja liquidez[cite: 3].
- **Sesgo Temporal:** La ventana de recolección capturará un periodo acotado de tiempo continuo, por lo que las conclusiones reflejarán las condiciones de volatilidad de ese régimen de mercado específico y no el comportamiento secular histórico.
- **Fuente Centralizada Única:** Los datos provienen exclusivamente del libro de órdenes de Binance Spot[cite: 2, 3]. Aunque Binance representa una cuota de mercado dominante, no consolida la totalidad del mercado global de criptoactivos ni el arbitraje con exchanges descentralizados (DEXs)[cite: 3].
- **Pérdida de Paquetes en Red:** Fluctuaciones o desconexiones en la conexión WebSocket pueden generar lagunas transaccionales. Se utilizará el identificador secuencial `a` para auditoría e identificación de huecos temporales, junto con mecanismos de reconexión automática[cite: 3].
- **Microestructura y Manipulación de Mercado:** El volumen reportado puede contener actividad de *wash trading* o distorsión por algoritmos de trading de alta frecuencia (HFT), por lo que las métricas de volumen deben tratarse con cautela estadística[cite: 3].

### Dilemas Éticos

El proyecto se desarrolla con propósitos estrictamente académicos y analíticos[cite: 3]. Sus resultados, estimaciones de correlación y visualizaciones no constituyen en ningún momento asesoramiento financiero ni recomendaciones de inversión. El sistema opera como un pipeline de monitoreo pasivo; no ejecuta operaciones, no genera órdenes automáticas ni interactúa con capital real, mitigando riesgos de *front-running* o manipulación de mercado. Adicionalmente, el consumidor de datos se mantendrá dentro de los límites de tasa de consumo (*rate limits*) y buenas prácticas del protocolo WebSocket de Binance para no generar sobrecargas en la infraestructura del proveedor.

### Conclusión primera entrega

El riesgo ético en materia de privacidad y manejo de datos sensibles es mínimo debido a la naturaleza pública, agregada y anónima del stream de transacciones de mercado[cite: 3]. Los principales aspectos de responsabilidad radican en la interpretación rigurosa de los sesgos de liquidez, la preservación de la integridad técnica del pipeline frente a posibles desconexiones y el uso puramente investigativo de los hallazgos analíticos[cite: 3].

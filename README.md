# proyecto-final
Proyecto final de la materia de Bases de Datos No Relacionales en el periodo Otoño 2026.

## Integrantes del Equipo

| Nombre Completo | Clave Única | GitHub |
| :--- | :--- | :--- |
|  | | |
| Luis Fernando Reyes Altamirano | 214734 | [LuisRyes](https://github.com/LuisRyes) |
| Sofia Velazquez Velazquez | 222048 | [sofivelqz](https://github.com/sofivelqz) |
| Diego Haro Sandoval | 209688| [DiegoHaroS](https://github.com/DiegoHaroS) |
| David Corzo Sánchez Ortiz | 217820 | [dacorzo](https://github.com/dacorzo) |

## Origen y Autoría

* **Entidad Responsable:** Binance Holdings Ltd. (plataforma global de intercambio de criptoactivos Binance.com).
* **Mecanismo de Recolección y Generación:**
  La información se origina directamente en el *Matching Engine* centralizado de Binance, alojado en sus centros de datos de ultra baja latencia. Este motor empareja órdenes de compra y venta (*limit* y *market orders*) en microsegundos dentro del libro de órdenes (*order book*).
* **Transmisión y Acceso Público:**
  Una vez ejecutadas y consolidadas las transacciones individuales generadas por una misma orden tomadora (*taker*), el sistema serializa el evento y lo emite en tiempo real a través de WebSockets sobre TCP/TLS. Binance expone este flujo de forma pública, abierta y gratuita, permitiendo la ingesta continua de datos de mercado sin requerir llaves de autenticación (API Keys) para la escucha de eventos.


## Diccionario de Datos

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
| Atributo | Nombre | Tipo de Dato | Definición Técnica / Significado |
| :--- | :--- | :--- | :--- |
| `e` | Event Type | String | Identificador del tipo de evento emitido por el stream (constante: `"aggTrade"`). |
| `E` | Event Time | Integer (int64) | Marca de tiempo Unix en milisegundos en la que el gateway emitió el evento. |
| `s` | Symbol | String | Par o ticker financiero negociado (ej. `"BNBBTC"`). |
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
|---|---|---|
| Cuantitativas | `p`(Price), `q`(Quantity) | 2 |
| Cualitativas | `e`(Event Type), `s`(Symbol), `m`(Is Buyer Maker), `M`(Ignore) | 4 |
| Identificadores | `a`(Aggregate Trade ID), `f`(First Trade ID), `l`(Last Trade ID) | 3 |
| Temporales | `E`(Event Time), `T`(Trade Time) | 2 |
| Texto no estructurado | Ninguno | 0 |
| **Total** | | **11** |

Los atributos `a`, `f` y `l` son valores enteros, pero su función es identificar registros por lo que no se consideran atributos cuantitativos. Aunque `p` y `q` se transmiten como cadenas de texto, representan valores numéricos que pueden convertirse para hacer cálculos. 

Los atributos `E` y `T` son timestamps Unix expresados en milisegundos, lo cual permite ordenarlos cronológicamente.

El stream no contiene texto no estructurado, ya que todos sus atributos tienen un formato definido.

## Consideraciones Éticas

### Manejo de datos sensibles

El stream `aggTrade` no contiene datos personales ni sensibles. Ninguno de los 11 atributos identifica a un usuario, cuenta, billetera o dirección IP: los campos `a`, `f` y `l` identifican operaciones, no personas, y el campo `m` solo indica el rol de mercado (maker o taker) de la operación, sin revelar quién la realizó. Además, los datos se obtienen de un canal público, abierto y sin autenticación, por lo que no se accede a información privada ni restringida.

Aun así, identificamos un riesgo a futuro: si el proyecto cruzara este stream con datos externos (por ejemplo, direcciones de billeteras en blockchain o información de cuentas), podría volverse posible reidentificar a participantes del mercado. Por ello, el alcance se limita a cruzar el stream únicamente con metadata de tokens y exchanges, que no contiene información personal.

### Riesgos de sesgo

| Tipo de sesgo | Descripción | Mitigación |
|---|---|---|
| Sesgo de selección | Elegir solo ciertos pares (p. ej. BTCUSDT, ETHUSDT) sobrerrepresenta los activos más líquidos y deja fuera los de bajo volumen. | Documentar los pares elegidos y el criterio de selección; no generalizar los resultados a todo el mercado. |
| Sesgo temporal | Capturar datos en una ventana corta puede reflejar condiciones atípicas (alta volatilidad, noticias, horarios de mayor actividad). | Registrar la fecha y duración de la captura, y señalar que los resultados corresponden a ese periodo. |
| Sesgo de fuente única | Binance es solo un exchange; sus operaciones no representan el mercado cripto completo. | Indicar explícitamente que el análisis aplica solo a Binance. |
| Pérdida de eventos | Las desconexiones del WebSocket (Binance cierra las conexiones cada 24 horas) o la saturación del consumidor pueden causar huecos en los datos. | Usar los IDs secuenciales (`a`) para detectar huecos y reconectar automáticamente. |
| Sesgo de interpretación | Interpretar `m` (maker/taker) como "compra o venta" o inferir intenciones de los participantes puede llevar a conclusiones erróneas. | Apegarse a la definición oficial de cada atributo del diccionario de datos. |
| Datos manipulados | El stream puede incluir operaciones de *wash trading* u otras prácticas de manipulación que inflan el volumen. | Reconocer esta limitación al interpretar volúmenes y precios. |

### Dilemas éticos

- **Asesoría financiera:** los resultados de este proyecto tienen fines académicos. No constituyen recomendaciones de inversión, y cualquier visualización o análisis debe aclararlo.
- **Uso indebido de la información:** un sistema de procesamiento en tiempo real podría adaptarse para estrategias de *front-running* o manipulación de mercado. El proyecto se limita al análisis y no ejecuta operaciones ni automatiza decisiones de compra o venta.
- **Detección de manipulación:** analizar patrones sospechosos sin evidencia suficiente puede llevar a acusaciones infundadas. Cualquier patrón detectado se presentará como un indicio estadístico, no como prueba de conducta ilícita.
- **Cumplimiento de términos de uso:** se respetan los límites de conexión y las condiciones de uso de la API pública de Binance, evitando sobrecargar sus servidores.

### Conclusión

El proyecto presenta un riesgo ético bajo en cuanto a privacidad, ya que los datos son públicos y anónimos. Los principales riesgos están en la interpretación de los resultados (sesgos de selección, temporalidad y fuente) y en el posible uso inadecuado de los análisis, por lo que se documentan las limitaciones del conjunto de datos y se aclara el alcance académico del trabajo.

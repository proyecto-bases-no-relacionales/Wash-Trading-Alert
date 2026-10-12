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

### Datos sensibles

El stream aggTrade no tiene datos personales. Ninguno de sus 11 atributos identifica a una persona, cuenta o billetera: los campos `a`, `f` y `l` solo identifican operaciones y `m` únicamente indica si el comprador fue maker o taker. Además, los datos vienen de un canal público de Binance que no requiere autenticación. El único riesgo sería cruzar el stream con datos externos que sí permitan identificar usuarios, por eso solo lo vamos a combinar con metadata de tokens y exchanges.

### Sesgos

- **Selección:** si solo analizamos pares muy líquidos como BTCUSDT o ETHUSDT, los resultados no representan a las monedas de bajo volumen.
- **Temporal:** capturar en una ventana corta puede reflejar condiciones atípicas del mercado, así que registraremos fecha y duración de la captura.
- **Fuente única:** los datos son solo de Binance, no de todo el mercado cripto.
- **Pérdida de eventos:** si el WebSocket se desconecta pueden faltar datos. Usaremos el ID `a` para detectar huecos.
- **Manipulación:** el volumen puede incluir operaciones de wash trading, por lo que hay que tomarlo con cuidado.

### Dilemas éticos

El proyecto es académico y sus resultados no son asesoría financiera. Tampoco ejecutamos operaciones ni automatizamos compras o ventas, para evitar un uso indebido como el front-running. Si llegamos a detectar patrones raros, los presentaremos como indicios y no como pruebas de manipulación. También respetaremos los límites de conexión de la API de Binance.

### Conclusión

El riesgo ético en privacidad es bajo porque los datos son públicos y anónimos. Los riesgos principales están en la interpretación de los resultados, por lo que documentamos las limitaciones del conjunto de datos.

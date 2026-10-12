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

## Enlaces a las APIs y documentación
**Binance:** wss://stream.binance.com:9443
**Documentación:** https://developers.binance.com/en/docs/introduction

## Resumen
Los WebSocket streams de Binance, uno de los marketplaces crypto más grandes del mundo, son un flujo de datos constantes en tiempo real. La API provee en tiempo real datos de las operaciones en formato JSON. Es importante notar que la información dada en el stream de transacciones no refleja información de transacciones privadas, sino información de mercado. Las operaciones se agrupan principalmente en: 
<ul>
  <li>Información sobre las operaciones</li>
  <li>Libro de órdenes en general</li>
  <li>Estadísticas agrupadas</li>
</ul>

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

El stream aggTrade no contiene datos personales. Ninguno de sus 11 atributos identifica a una persona, cuenta o billetera: los campos `a`, `f` y `l` identifican operaciones y el campo `m` solo indica si el comprador actuó como maker o taker. Los datos provienen de un canal público de Binance que no requiere autenticación, por lo que no se accede a información privada. El único riesgo posible sería cruzar el stream con datos externos que permitan identificar usuarios; por ello, el enriquecimiento se limita a datasets estáticos de metadata de tokens y pares de trading [por ejemplo, el endpoint público exchangeInfo de Binance y un dataset de metadata de criptomonedas], que no contienen información personal. Aun así, el acceso a los datos almacenados se restringe mediante roles y permisos en cada capa de la arquitectura.

### Sesgos

- **Selección:** se capturarán únicamente los pares [BTCUSDT, ETHUSDT, BNBUSDT, SOLUSDT y XRPUSDT], todos de alta liquidez, por lo que los resultados no representan a las monedas de bajo volumen.
- **Temporal:** la captura abarcará [48 horas, del DD/MM/2026 al DD/MM/2026], por lo que las conclusiones corresponden a ese periodo y no al comportamiento general del mercado.
- **Fuente única:** los datos provienen solo de Binance y no reflejan el mercado cripto completo.
- **Pérdida de eventos:** las desconexiones del WebSocket pueden generar huecos en los datos. Se utiliza el identificador secuencial `a` para detectarlos y se implementa reconexión automática.
- **Manipulación:** el volumen puede incluir operaciones de wash trading, por lo que debe interpretarse con cautela.

### Dilemas éticos

El proyecto tiene fines académicos y sus resultados no constituyen asesoría financiera. El sistema no ejecuta operaciones ni automatiza decisiones de compra o venta, lo que evita un uso indebido como el front-running. Los patrones atípicos que se lleguen a detectar se presentan como indicios estadísticos y no como pruebas de manipulación. Además, se respetan los límites de conexión de la API pública de Binance.

### Conclusión

El riesgo ético en materia de privacidad es bajo, ya que los datos son públicos y anónimos. Los riesgos principales están en la interpretación de los resultados, por lo que se documentan las limitaciones del conjunto de datos y el alcance académico del proyecto.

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

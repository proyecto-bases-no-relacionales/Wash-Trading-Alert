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

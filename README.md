# Trabajo Práctico: Sistema de Alquiler de Bicicletas

- Periodo: 1C - 2026
- Corrector: Carolina Di Matteo
- Grupo: moore_law.sleep()

## Integrantes

- Estefano Polizzi 110075
- Santiago Bautista Trezeguet 110343
- Agustin Pérez Romano 109367

---

## Índice

1. [Introducción](#1-introducción)
2. [Arquitectura general](#2-arquitectura-general)
3. [Herramientas de concurrencia distribuida](#3-herramientas-de-concurrencia-distribuida)
4. [Manejo de bicicletas en viaje y detección de robo](#4-manejo-de-bicicletas-en-viaje-y-detección-de-robo)
5. [Entidad: Estacion](#5-entidad-estacion)
6. [Entidad: Usuario](#6-entidad-usuario)
7. [Entidad: Pagos](#7-entidad-pagos)
8. [Compilación y ejecución](#8-compilación-y-ejecución)
9. [Tests automatizados](#9-tests-automatizados)
10. [Cambios desde la primera entrega](#10-cambios-desde-la-primera-entrega)

---

## 1. Introducción

El sistema modela el alquiler y devolución automatizado de bicicletas en una ciudad. Está compuesto por estaciones distribuidas geográficamente, usuarios con una aplicación móvil y un servicio centralizado de pagos. Toda la implementación está en Rust usando **Actix** como framework de actores y **serde_json** para la serialización de mensajes.

En el caso normal, el usuario consulta, alquila y devuelve bicicletas conectándose por TCP a la estación más cercana. La estación coordina con Pagos para la pre-autorización o el cobro y actualiza la disponibilidad física de inmediato. El caso offline es una degradación: si una estación no puede alcanzar a Pagos o al líder de zona, sigue atendiendo usuarios que estén físicamente cerca, acepta la bicicleta y encola la operación para resolverla cuando vuelva la conectividad. La separación entre disponibilidad física y cobro es intencional: la bicicleta no queda retenida por esperar al pago.

### Flujo general

![Flujo general](data/img/flujo-general.png)

---

## 2. Arquitectura general

El sistema tiene tres aplicaciones independientes, cada una en su propio proceso. `estacion` corre una instancia por estación física y se encarga de gestionar los slots, atender usuarios y participar en el anillo de su zona. `usuario` simula la app móvil y permite consultar disponibilidad, alquilar y devolver bicicletas. `pagos` es una única instancia que coordina los cobros mediante 2PC y actúa como fuente de verdad de las bicis en viaje. Los tres procesos se lanzan por separado, normalmente en terminales distintas.

### 2.1 Diagrama de procesos y comunicación

![Diagrama de procesos y comunicación](data/img/procesos-y-comunicación.png)

Cada zona tiene un anillo lógico de estaciones para el algoritmo de elección de líder. Cada estación solo conoce a su sucesor, lo que minimiza el tráfico del anillo. Todas las estaciones se comunican directamente con Pagos por TCP, ya que cualquiera puede recibir una devolución y necesita consultar la transacción abierta de una bici. El líder de zona no intermedia en los cobros: su responsabilidad es agregar la disponibilidad de la zona y llevar el registro de bicis en viaje. La flecha punteada del diagrama representa la notificación que llega a la estación origen cuando se cierra una transacción cross-zona y que luego se propaga al líder para actualizar ese seguimiento.

### 2.2 Actores dentro de cada proceso

**Proceso `estacion`:**

![Actores dentro del proceso estacion](data/img/actores-dentro-de-proceso-estacion.png)

La lógica del anillo (elección, heartbeats) vive dentro del mismo `EstacionActor` como handlers adicionales. No se separa en un actor aparte para evitar la complejidad de compartir estado entre actores del mismo proceso.

**Proceso `usuario`:** contiene un único `UsuarioActor` que lee comandos de stdin, mantiene el estado del alquiler activo y la caché local de estaciones, y se comunica con la estación más cercana por TCP.

![Actores dentro del proceso usuario](data/img/actores-dentro-de-proceso-usuario.png)

**Proceso `pagos`:** contiene un `PagosCoordinadorActor` que recibe conexiones TCP de las estaciones y un `LogActor` que se encarga de escribir el write-ahead log en disco antes de cada decisión.

![Actores dentro del proceso pagos](data/img/actores-dentro-de-proceso-pagos.png)

---

## 3. Herramientas de concurrencia distribuida

### 3.1 Elección de líder: Algoritmo Ring

Cada zona tiene un anillo lógico de estaciones ordenadas por ID. El líder de zona es el nodo con mayor ID entre los vivos. Se eligió el algoritmo Ring por sobre el Bully porque cada estación solo necesita conocer a su sucesor, mientras que el Bully requiere conocer y contactar a todos los nodos de mayor ID simultáneamente, lo que genera más mensajes en la red.

Cuando una estación detecta que no recibe heartbeats del líder, inicia la elección enviando un mensaje `Election` con su ID al sucesor. Cada nodo agrega su ID y lo reenvía. Si el sucesor no responde, lo salta usando la lista del JSON de configuración. Cuando el mensaje da la vuelta completa, el iniciador elige el mayor ID de la lista, lo anuncia como nuevo líder con un mensaje `Coordinator` y lo propaga por el anillo.

Las conexiones TCP del anillo son efímeras: se abre una conexión nueva por cada mensaje y se cierra al terminar el envío (fire-and-forget). La caída del sucesor se detecta en el momento del envío, cuando `connect_timeout` falla. En ese caso, la estación usa la lista del JSON de configuración para saltar al siguiente nodo vivo y reenviar el mensaje pendiente.

![Algoritmo Ring - elección de líder](data/img/algoritmo-ring.png)

### 3.2 Commit en dos fases (2PC)

Se usa para garantizar que el cobro y la actualización del estado físico ocurran de forma consistente. **Pagos es siempre el coordinador del 2PC y las estaciones son siempre los participantes**, sin excepción. Cuando una estación envía `IniciarPreAutorizacion` o `IniciarCobro` a Pagos, está disparando el inicio del protocolo, pero la coordinación (decisión de Commit o Abort, write-ahead log de la decisión) recae exclusivamente en Pagos. La razón de usar 2PC es que el sistema no puede permitirse que Pagos confirme un cobro mientras la estación no refleja el cambio físico, ni que la estación libere o acepte una bici sin que la decisión quede registrada de forma durable.

En la Fase 1, la estación le avisa a Pagos que quiere iniciar un cobro. Pagos escribe `PREPARE` en su write-ahead log y le envía un `Prepare` a la estación. La estación verifica que puede cumplir su parte, escribe `READY` en su propio log y responde `Ready`.

En la Fase 2, Pagos escribe `COMMIT` en el log, cobra la tarjeta y envía `Commit` a la estación. La estación libera el slot, escribe `COMMIT` en su log y responde `Finished`.

El write-ahead log es clave para la recuperación: si Pagos se cae después de escribir `COMMIT` pero antes de enviarlo, al reiniciar lee el log y reenvía el mensaje. Si se cae antes de escribir `COMMIT`, decide `ABORT` porque no puede saber si el participante respondió `Ready`. Ese registro previo a la acción evita cobrar dos veces o dejar una transacción en un estado ambiguo tras una caída.

![Flujo 2PC - devolución](data/img/flujo-2pc.png)

Al completarse exitosamente, el `Commit` libera la pre-autorización congelada al alquilar. Si la bici no es devuelta, el líder envía `CobrarPorRobo` a Pagos tras cumplirse el `timeout_robo_horas`, que recién en ese momento cobra el `monto_seguridad`.

---

## 4. Manejo de bicicletas en viaje y detección de robo

### 4.1 Principio de diseño

La estación que recibe la bici es quien efectúa el cobro, no la de origen. La estación destino verifica físicamente que la bici llegó, consulta a Pagos por el ID de la bici para obtener el timestamp de salida, calcula la duración real del viaje y lanza el cobro. Pagos mantiene un índice `bici_id → txn_id` y es la fuente de verdad global: cualquier estación de cualquier zona puede encontrar la transacción abierta de una bici y saber desde cuándo está en viaje.

### 4.2 Pre-autorización y cobro

Al alquilar, la estación congela un **monto fijo de seguridad** (`monto_seguridad` del JSON de configuración) en la tarjeta del usuario. Este monto no se debita: es solo una garantía que se libera cuando el usuario devuelve la bici. Al devolver, se cobra únicamente la **duración real del viaje** y la pre-autorización queda liberada. El monto de seguridad solo se cobra si la bici nunca es devuelta.

### 4.3 Flujo normal (misma zona)

Cuando un usuario alquila una bici, la estación inicia la pre-autorización 2PC con Pagos. Una vez exitosa, libera la bici y notifica al líder de zona con `BiciSalio`, que registra la bici en `bicis_en_viaje`.

Cuando el usuario devuelve la bici en una estación de la misma zona, esa estación acepta la bici físicamente, la marca como disponible de inmediato y notifica al líder de zona con `BiciDevuelta`. En paralelo consulta a Pagos por el ID de la bici, obtiene el `timestamp_inicio` de la transacción, calcula la duración y lanza el cobro 2PC. El cobro no bloquea la disponibilidad de la bici: un usuario que llega después ya puede verla libre aunque el pago siga en curso.

### 4.4 Devolución en otra zona (cross-zona)

El usuario puede devolver la bici en cualquier estación de la ciudad, aunque sea de una zona diferente a la de origen. La devolución cross-zona usa el mismo cobro que una devolución normal; la diferencia está solo en la notificación de seguimiento. La estación destino acepta la bici y la libera físicamente de inmediato. Luego Pagos notifica a la estación origen, que reenvía la novedad a su líder para eliminar la bici de `bicis_en_viaje`.

```
Est_C (belgrano) recibe bici B-042
Est_C → Pagos: ConsultarTransaccion { bici_id: B-042 }
Pagos → Est_C: TXN-001, timestamp_inicio, estacion_origen: Est_A
Est_C → Pagos: IniciarCobro { txn_id: TXN-001, duracion, monto }
2PC exitoso → cobro real, pre-autorización liberada
Pagos → Est_A: BiciDevueltaEnOtraZona { bici_id: B-042, txn_id: TXN-001 }
Est_A → Líder palermo: BiciDevuelta { bici_id: B-042 }
Líder palermo elimina B-042 de bicis_en_viaje
```

Si la estación origen está offline cuando llega la notificación de Pagos, la encola y la procesa al reconectarse.

### 4.5 El problema: devolución en estación offline

Si la estación que recibe la bici no tiene conexión, no puede notificar a Pagos ni al líder. El líder sigue viendo la bici como en viaje. Si se cobrara el monto de seguridad apenas se cumple el primer timeout, se estaría penalizando al usuario por un problema de conectividad de la estación, no por un robo real.

### 4.6 Solución: dos timeouts y cola offline

Para evitar cobros injustos se usan dos timeouts configurables:

El primero, `timeout_alerta_horas` (por ejemplo 24 horas), marca la bici como `SospechosaDeRobo` en el líder y genera un registro en el log, pero **no cobra nada**. Esto le da tiempo suficiente a una estación offline para reconectarse y reportar la devolución.

El segundo, `timeout_robo_horas` (por ejemplo 72 horas), confirma el robo y recién ahí cobra el `monto_seguridad`. A ese punto es razonable asumir que la bici no va a volver.

Mientras tanto, la estación offline acepta la bici de todas formas y guarda la operación en su `cola_offline`. Cuando recupera la conexión, consulta a Pagos por el ID de la bici. Si la transacción sigue abierta, inicia el cobro 2PC normal y notifica al líder, que cancela la sospecha. Si la transacción ya fue cobrada por robo confirmado, la estación lo registra en su log como devolución tardía sin cobro adicional.

### 4.7 Falla de cobro por fondos insuficientes

Si la pre-autorización falla al alquilar estando Pagos disponible (tarjeta sin fondos), Pagos responde `NotReady` y la estación no libera la bici.

Si la estación está offline al alquilar, acepta el pedido y encola la pre-autorización en `cola_offline`. Al reconectarse, Pagos valida la tarjeta retroactivamente. Si la tarjeta falla en ese momento, la transacción queda marcada como `DeudaPendiente` en el log de Pagos y la bici ya fue entregada.

Si el cobro real falla al devolver, la bici se registra igualmente como devuelta pero la transacción queda marcada como `DeudaPendiente` en el log de Pagos.

Las deudas pendientes quedan registradas en el log para reconciliación externa. El sistema no bloquea al usuario ni intenta cobrar deudas anteriores en operaciones futuras: garantizar consistencia financiera sin conexión excede el alcance del sistema. En una implementación de producción, un proceso externo gestionaría estos registros.

### 4.8 Ciclo de vida de una bici

![Ciclo de vida de una bicicleta](data/img/ciclo-de-vida-bici.png)

---

## 5. Entidad: Estacion

### 5.1 Finalidad

Gestiona los slots físicos, atiende a los usuarios (alquiler, devolución, consulta de disponibilidad), participa en el anillo de elección de líder de su zona, actúa como participante del 2PC con Pagos, y cuando es líder lleva el registro de bicis en viaje.

### 5.2 Estado interno

```rust
/// Actor principal de la estación.
pub struct EstacionActor {
    /// Identificador único de la estación.
    pub id: EstacionId,
    /// Zona geográfica a la que pertenece.
    pub zona_id: String,
    /// Coordenadas geográficas (latitud, longitud).
    pub ubicacion: (f64, f64),
    /// Slots físicos de la estación (entre 10 y 20).
    pub slots: Vec<Slot>,
    /// Rol actual en el anillo de la zona.
    pub rol: RolZona,
    /// Sucesor en el anillo (dirección TCP).
    pub sucesor: Option<SocketAddr>,
    /// Lista ordenada de estaciones de la zona (leída del JSON).
    pub anillo_zona: Vec<EstacionInfo>,
    /// Vista de disponibilidad de la zona, actualizada por el líder.
    pub vista_zona: HashMap<EstacionId, ResumenEstacion>,
    /// Dirección TCP del proceso de pagos.
    pub addr_pagos: SocketAddr,
    /// Operaciones pendientes de procesar al recuperar conexión.
    pub cola_offline: Vec<OperacionPendiente>,
    /// Bicis actualmente en viaje. Solo se usa cuando el rol es Lider.
    pub bicis_en_viaje: HashMap<BiciId, BiciEnViaje>,
}

/// Slot físico de la estación.
pub struct Slot {
    /// Identificador del slot.
    pub id: SlotId,
    /// Estado actual.
    pub estado: EstadoSlot,
}

/// Estado posible de un slot.
pub enum EstadoSlot {
    /// Sin bicicleta, disponible para recibir una devolución.
    Libre,
    /// Con una bicicleta disponible para alquilar.
    Ocupado { bici_id: BiciId },
}

/// Rol de la estación en el anillo de su zona.
pub enum RolZona {
    Lider { seguidores: Vec<EstacionId> },
    Seguidor { lider_id: EstacionId, lider_addr: SocketAddr },
    /// Estado transitorio durante la ejecución del algoritmo Ring.
    EnEleccion,
}

/// Bicicleta actualmente en viaje (solo relevante para el líder).
pub struct BiciEnViaje {
    pub bici_id: BiciId,
    pub usuario_id: UsuarioId,
    pub txn_id: TxnId,
    pub estacion_origen: EstacionId,
    pub timestamp_salida: SystemTime,
    /// Estado actual del seguimiento.
    pub estado: EstadoBiciEnViaje,
    /// Tiempo hasta marcar como sospechosa sin cobrar (del JSON de config).
    pub timeout_alerta: Duration,
    /// Tiempo hasta confirmar robo y cobrar monto de seguridad (del JSON de config).
    pub timeout_robo: Duration,
}

/// Estado del seguimiento de una bici en viaje.
pub enum EstadoBiciEnViaje {
    /// Viaje normal en curso.
    EnViaje,
    /// Superó el primer timeout. Se registra en log pero no se cobra.
    SospechosaDeRobo { desde: SystemTime },
    /// Superó el segundo timeout. Se cobró el monto de seguridad.
    ConfirmadaRobada,
}

/// Operación pendiente para procesar al recuperar conectividad.
pub struct OperacionPendiente {
    pub tipo: TipoOperacionPendiente,
    pub timestamp: SystemTime,
}

/// Tipos de operaciones que pueden quedar pendientes.
pub enum TipoOperacionPendiente {
    /// Devolución aceptada sin poder contactar a Pagos.
    Devolucion {
        bici_id: BiciId,
        usuario_id: UsuarioId,
        tarjeta: Tarjeta,
        timestamp_salida: SystemTime,
    },
    /// Pre-autorización de alquiler aceptada sin poder contactar a Pagos.
    /// Si al procesar Pagos rechaza la tarjeta, queda como deuda pendiente en el log.
    PreAutorizacion {
        txn_id: TxnId,
        bici_id: BiciId,
        usuario_id: UsuarioId,
        tarjeta: Tarjeta,
        monto_seguridad: f64,
        timestamp: SystemTime,
    },
}
```

### 5.3 Mensajes que recibe

**Desde usuarios (TCP):**

- `LlegaUsuario { usuario_id, slot_id, tarjeta }`: si el slot está en estado `Ocupado`, intenta la pre-autorización 2PC con Pagos. Si Pagos no está disponible, acepta el alquiler de todas formas y encola la pre-autorización en `cola_offline`. Marca el slot como `Libre` y libera la bici al usuario en ambos casos. Si el slot está `Libre`, rechaza el pedido.
- `DevolverBici { usuario_id, bici_id, slot_id, timestamp_salida }`: acepta la bici físicamente, la marca como `Libre` y libera al usuario de inmediato. En paralelo consulta la transacción a Pagos e inicia el cobro 2PC. Si Pagos no está disponible, encola la operación en `cola_offline`.
- `ConsultaDisponibilidad { ubicacion }`: responde con `vista_zona`.

**Desde Pagos (TCP) — protocolo 2PC:**

- `Prepare { txn_id, bici_id }`: verifica el estado del slot, escribe `READY` en log y responde `Ready` o `NotReady`.
- `Commit { txn_id, monto }`: confirma el cambio de estado del slot, escribe `COMMIT` en log y responde `Finished`.
- `Abort { txn_id }`: revierte el estado del slot.

**Desde el anillo (TCP) — algoritmo Ring:**

- `Election { candidatos }`: agrega su ID y reenvía al sucesor. Si el mensaje dio la vuelta completa (es el iniciador), lo convierte en `Coordinator`.
- `Coordinator { lider_id, anillo }`: actualiza `rol` y `sucesor`. Si es el nuevo líder, comienza a enviar heartbeats y activa el timer de detección de robo.
- `Heartbeat { lider_id }`: reinicia el timer de detección de caída del líder.

**Solo cuando es líder:**

- `ActualizacionLocal { estacion_id, resumen }`: actualiza `vista_zona` con el nuevo estado de la seguidora y propaga `ActualizacionZona` al resto.
- `BiciDevuelta { bici_id, txn_id }`: elimina la bici de `bicis_en_viaje`.
- `TickRobo` (timer interno de Actix): recorre `bicis_en_viaje`. Para bicis en estado `EnViaje` que superaron `timeout_alerta`, las pasa a `SospechosaDeRobo` y registra en log. Para bicis en estado `SospechosaDeRobo` que superaron `timeout_robo`, envía `CobrarPorRobo` a Pagos y las marca como `ConfirmadaRobada`.

### 5.4 Mensajes que envía

**Hacia usuarios (TCP):**

- `RespuestaAlquiler { ok: bool, bici_id: Option<BiciId>, error: Option<String> }`: resultado del intento de alquiler. Si `ok` es `false`, `error` contiene el motivo.
- `RespuestaDevolucion { ok: bool, monto: Option<f64>, error: Option<String> }`: resultado de la devolución. Si `ok` es `true`, `monto` contiene el importe cobrado.
- `RespuestaConsulta { vista_zona: HashMap<EstacionId, ResumenEstacion> }`: disponibilidad actual de la zona.

**Hacia Pagos (TCP):**

- `IniciarPreAutorizacion { txn_id: TxnId, tarjeta: Tarjeta, monto_seguridad: f64, bici_id: BiciId, estacion_id: EstacionId, timestamp: SystemTime }`: inicia la pre-autorización al alquilar. El monto es fijo y viene del JSON de configuración, no del viaje.
- `ConsultarTransaccion { bici_id: BiciId }`: busca la transacción abierta de una bici al recibir una devolución.
- `IniciarCobro { txn_id: TxnId, bici_id: BiciId, duracion_mins: u32, monto: f64, estacion_id: EstacionId }`: inicia el cobro al devolver una bici.
- `CobrarPorRobo { txn_id: TxnId }` (solo líder): dispara el cobro del monto de seguridad cuando se confirma el robo tras el segundo timeout.
- `Ready { txn_id: TxnId }` / `NotReady { txn_id: TxnId }`: respuesta de la estación a un `Prepare` del 2PC.
- `Finished { txn_id: TxnId }`: confirma que el `Commit` fue ejecutado.

**Hacia el sucesor en el anillo (TCP):**

- `Election { candidatos: Vec<EstacionId> }`: mensaje de elección que circula por el anillo.
- `Coordinator { lider_id: EstacionId, anillo: Vec<EstacionId> }`: anuncia el nuevo líder elegido.

**Hacia todas las estaciones de la zona (solo líder, TCP):**

- `Heartbeat { lider_id: EstacionId }`: señal periódica enviada directamente a cada estación de la zona (no circula por el anillo). Permite a cada seguidor detectar la caída del líder por ausencia de heartbeats.

**Hacia el líder de zona (TCP):**

- `ActualizacionLocal { estacion_id: EstacionId, resumen: ResumenEstacion }`: notifica un cambio en el estado de los slots.
- `BiciSalio { bici_id: BiciId, usuario_id: UsuarioId, txn_id: TxnId, timestamp: SystemTime, estacion_id: EstacionId }`: notifica que una bici fue liberada al usuario.
- `BiciDevuelta { bici_id: BiciId, txn_id: TxnId }`: notifica que una bici fue devuelta en esta misma zona.
- `BiciDevueltaEnOtraZona { bici_id: BiciId, txn_id: TxnId, estacion_destino: EstacionId }`: enviado por Pagos a la estación origen cuando la devolución fue cross-zona; la estación origen lo reenvía a su líder.

**Hacia seguidoras (solo líder, TCP):**

- `ActualizacionZona { vista: HashMap<EstacionId, ResumenEstacion> }`: propaga la vista agregada de disponibilidad de la zona.

### 5.5 Protocolo

Transporte TCP para todas las comunicaciones. Los mensajes son JSON delimitados por `\n` con un campo `"tipo"`, serializados con `serde_json`. La estación mantiene un log local en disco (JSON lines) para las operaciones 2PC pendientes y la cola offline.

### 5.6 Casos de interés

**Alquiler normal:** el usuario se conecta a la estación y envía `LlegaUsuario`. La estación verifica que el slot está en estado `Ocupado`, inicia la pre-autorización 2PC con Pagos por el `monto_seguridad` fijo y, una vez exitosa, marca el slot como `Libre`, responde al usuario con `RespuestaAlquiler` y notifica al líder con `BiciSalio`.

**Devolución normal:** el usuario envía `DevolverBici`. La estación acepta la bici físicamente, marca el slot como `ocupado` de inmediato y notifica al líder con `BiciDevuelta`. En paralelo consulta a Pagos por la transacción abierta de esa bici, obtiene el `timestamp_inicio`, calcula la duración y lanza el cobro 2PC por el monto real del viaje. Al completarse, la pre-autorización queda liberada.

**Devolución cross-zona:** igual que la devolución normal, pero al cerrar la transacción Pagos envía `BiciDevueltaEnOtraZona` a la estación origen. La estación origen lo reenvía al líder de su zona para que elimine la bici de `bicis_en_viaje`.

**Caída del líder:** una seguidora detecta que no recibe heartbeats y dispara el algoritmo Ring. El nuevo líder, al asumir el rol, lee `bicis_en_viaje.json` del disco (persistido por el líder anterior en cada cambio) para reconstruir `bicis_en_viaje` sin depender de Pagos. Si el archivo no existe o está desactualizado, consulta a Pagos como respaldo.

**Pagos caído durante alquiler:** si la estación intenta iniciar la pre-autorización y Pagos no responde (timeout de conexión TCP), la estación acepta el alquiler de todas formas, encola la pre-autorización en `cola_offline` y libera la bici. Un timer periódico reintenta la cola cuando Pagos vuelva. Si al procesar la cola la tarjeta no tiene fondos, la transacción queda como deuda pendiente en el log de Pagos.

**Pagos caído durante devolución:** la estación acepta la bici, la libera físicamente de inmediato, encola la operación en `cola_offline` y responde al usuario. Un timer periódico reintenta procesar la cola cuando Pagos vuelva a estar disponible. El líder no dispara el cobro de seguridad hasta que se cumplan los timeouts configurados, lo que da margen para que esto se resuelva.

**Estación cae durante el 2PC:** si la estación cae después de enviar `Ready` pero antes de recibir `Commit`, Pagos espera el `Finished` y al no recibirlo en el timeout reenvía el `Commit`. Cuando la estación vuelve a estar activa, lee su log local y, si encuentra una transacción en estado `READY` sin `COMMIT`, consulta a Pagos para ejecutar o revertir según corresponda.

**Sospecha de robo:** el líder detecta que una bici lleva más de `timeout_alerta_horas` sin devolverse. La pasa a `SospechosaDeRobo` y lo registra en el log, pero no cobra nada. Si antes de cumplirse `timeout_robo_horas` llega una notificación de devolución (incluso tardía desde una estación que estuvo offline), el líder cancela la sospecha y Pagos procesa el cobro real. Si se cumple `timeout_robo_horas` sin devolución, Pagos cobra el `monto_seguridad`.

**Estado `EnEleccion`:** mientras la estación está ejecutando el algoritmo Ring (rol transitorio `EnEleccion`), sigue atendiendo mensajes de usuarios con normalidad — los alquileres y devoluciones no se bloquean. Los mensajes del 2PC (`Prepare`, `Commit`, `Abort`) también se procesan normalmente ya que no dependen del rol. Los mensajes propios del anillo (`Election`, `Coordinator`) tienen prioridad y se procesan en orden por el mailbox del actor. Una vez resuelto el `Coordinator`, el actor actualiza su rol y retoma el comportamiento normal.

---

## 6. Entidad: Usuario

### 6.1 Finalidad

Simula la app móvil. Permite consultar la disponibilidad de estaciones cercanas, alquilar y devolver bicicletas. Cuando no hay conexión, usa una caché local en disco para mostrar el último estado conocido.

### 6.2 Estado interno

```rust
/// Actor de la aplicación del usuario.
pub struct UsuarioActor {
    /// Identificador del usuario.
    pub id: UsuarioId,
    /// Coordenadas actuales del usuario.
    pub ubicacion: (f64, f64),
    /// Datos de la tarjeta de crédito.
    pub tarjeta: Tarjeta,
    /// Bicicleta en uso actualmente, si hay alguna.
    pub bici_en_uso: Option<AlquilerActivo>,
    /// Caché local de estaciones, persistida en disco.
    pub cache_estaciones: Vec<EstacionCache>,
}

/// Datos del alquiler en curso.
pub struct AlquilerActivo {
    pub bici_id: BiciId,
    pub timestamp_inicio: SystemTime,
    pub estacion_origen: EstacionId,
}

/// Entrada de la caché local de estaciones.
pub struct EstacionCache {
    pub estacion_id: EstacionId,
    pub addr: SocketAddr,
    pub ubicacion: (f64, f64),
    pub bicis_disponibles: u32,
    pub slots_libres: u32,
    pub ultimo_update: SystemTime,
}

/// Datos de la tarjeta de crédito del usuario.
pub struct Tarjeta {
    /// Número de tarjeta (simulado).
    pub numero: String,
    /// Límite disponible.
    pub limite: f64,
}
```

El usuario lee `config/topologia.json` al arrancar como semilla inicial: de ahí obtiene las direcciones y coordenadas de todas las estaciones. Esto le permite calcular cuál es la más cercana a su ubicación en el primer uso, antes de tener ninguna caché propia. A partir de la primera consulta exitosa, mantiene la caché local en `cache_estaciones.json` que se actualiza con cada respuesta recibida.

### 6.3 Mensajes que recibe

**Desde stdin:** `ComandoConsultar`, `ComandoAlquilar { slot_id }`, `ComandoDevolver { estacion_id, slot_id }`.

**Desde la estación (TCP):** `RespuestaAlquiler` (actualiza `bici_en_uso`), `RespuestaDevolucion` (limpia `bici_en_uso` y muestra monto), `RespuestaConsulta` (actualiza la caché en disco y muestra disponibilidad).

### 6.4 Mensajes que envía

**Hacia la estación (TCP):** `ConsultaDisponibilidad { ubicacion }`, `LlegaUsuario { usuario_id, slot_id, tarjeta }`, `DevolverBici { usuario_id, bici_id, slot_id, timestamp_salida }`.

### 6.5 Protocolo

TCP hacia la estación. JSON delimitado por `\n`, serializado con `serde_json`. La caché de estaciones se persiste en `cache_estaciones.json`. El usuario abre una conexión TCP nueva por cada operación (consulta, alquiler, devolución) y la cierra al recibir la respuesta; no mantiene una conexión persistente.

Para elegir la estación más cercana, el usuario calcula la distancia euclídea entre su ubicación `(lat, lon)` y la de cada estación conocida (del `topologia.json` o de la caché), y elige la de menor distancia. Es una aproximación válida para distancias cortas dentro de una misma ciudad.

### 6.6 Casos de interés

**Con conectividad:** el usuario ejecuta un comando desde stdin, la app se conecta a la estación más cercana por TCP y envía el mensaje correspondiente. La respuesta se muestra por consola y se actualiza el estado local. La disponibilidad que ve el usuario es la que tiene la estación en su `vista_zona`, que el líder propaga periódicamente. Si hay un breve delay entre que un slot cambia y la propagación llega, el usuario puede ver datos levemente desactualizados — es consistencia eventual y es el comportamiento esperado.

**Sin conectividad:** al intentar consultar, la conexión TCP falla y la app muestra el último estado conocido de la caché local, con una advertencia indicando que los datos pueden estar desactualizados.

**Devolución en estación offline:** el usuario se conecta físicamente a una estación que no tiene internet pero sí acepta conexiones locales. La estación acepta la bici y encola el cobro. El usuario recibe confirmación de la devolución aunque el cobro se procese más tarde.

---

## 7. Entidad: Pagos

### 7.1 Finalidad

Coordina los cobros y pre-autorizaciones usando el protocolo 2PC. Mantiene el índice `bici_id → txn_id` para que cualquier estación pueda encontrar la transacción abierta de una bici, independientemente de en qué zona se alquiló. Persiste todas las decisiones en un write-ahead log para recuperarse ante caídas.

Pagos es un proceso único sin replicación. Si cae, tanto los alquileres como las devoluciones se encolan en `cola_offline` de cada estación y se procesan al recuperarse. Ninguna operación física queda bloqueada: las bicis se liberan y se aceptan de todas formas. La complejidad de un coordinador 2PC replicado (que requeriría consenso distribuido) excede el alcance del trabajo.

### 7.2 Estado interno

```rust
/// Coordinador central de pagos.
pub struct PagosCoordinadorActor {
    /// Transacciones activas y recientes.
    pub transacciones: HashMap<TxnId, Transaccion>,
    /// Índice para encontrar la transacción de una bici por su ID.
    pub bicis_activas: HashMap<BiciId, TxnId>,
    /// Actor de persistencia (usado para recovery al arrancar).
    _log: Addr<LogActor>,
    /// Handle directo al archivo WAL para escrituras síncronas antes de cada decisión.
    log_file: File,
    /// Mapa estacion_id → zona_id, construido desde la topología al arrancar.
    estacion_zona: HashMap<EstacionId, String>,
    /// Mapa estacion_id → addr TCP, usado para notificaciones cross-zona.
    estacion_addr: HashMap<EstacionId, SocketAddr>,
}

/// Una transacción de pago.
pub struct Transaccion {
    pub txn_id: TxnId,
    pub estado: EstadoTxn,
    pub tipo: TipoTransaccion,
    pub tarjeta: Tarjeta,
    pub monto: f64,
    pub bici_id: BiciId,
    pub estacion_id: EstacionId,
    pub timestamp_inicio: SystemTime,
}

/// Estado de una transacción en el protocolo 2PC.
pub enum EstadoTxn {
    Prepared,
    Committed,
    Aborted,
    /// Estación confirmó con Finished.
    Finalizada,
    /// Cobro fallido al procesar la cola offline. Registrado para reconciliación externa.
    DeudaPendiente { motivo: String },
}

/// Tipo de transacción.
pub enum TipoTransaccion {
    /// Congela el monto fijo de seguridad al alquilar. No se debita si hay devolución normal.
    PreAutorizacion { monto_seguridad: f64 },
    /// Cobra la duración real del viaje al devolver. Libera la pre-autorización.
    /// `estacion_destino` permite detectar si es una devolución cross-zona en `Finished`.
    Cobro { duracion_mins: u32, estacion_destino: EstacionId },
    /// Cobra el monto de seguridad tras confirmarse el robo (segundo timeout).
    CobrarPorRobo,
}

/// Actor de persistencia del write-ahead log.
pub struct LogActor {
    pub path: PathBuf,
}
```

### 7.3 Mensajes que recibe

**Desde estaciones (TCP):**

- `IniciarPreAutorizacion { txn_id, tarjeta, monto_seguridad, bici_id, estacion_id, timestamp }`: crea la transacción, escribe `PREPARE` en log, envía `Prepare` a la estación y registra en `bicis_activas`. El `monto_seguridad` es el monto fijo de la configuración.
- `IniciarCobro { txn_id, bici_id, duracion_mins, monto, estacion_id }`: escribe `PREPARE` en log y envía `Prepare` a la estación. Al completarse exitosamente, libera la pre-autorización y envía `BiciDevueltaEnOtraZona` a la estación origen si la devolución fue cross-zona.
- `ConsultarTransaccion { bici_id }`: busca en `bicis_activas` y responde con la transacción abierta (incluyendo `timestamp_inicio`) o `None`.
- `Ready { txn_id }`: escribe `COMMIT` en log, ejecuta el cobro y envía `Commit` a la estación.
- `NotReady { txn_id }`: escribe `ABORT` en log y envía `Abort` a la estación.
- `Finished { txn_id }`: marca la transacción como `Finalizada` y la elimina de `bicis_activas`.
- `ConsultarTransaccionesActivas { zona_id }`: devuelve todas las transacciones abiertas cuya estación origen pertenece a esa zona. Lo usa el nuevo líder al asumir el rol para reconstruir `bicis_en_viaje`.
- `CobrarPorRobo { txn_id }`: escribe `COMMIT` en log, cobra el `monto_seguridad` y envía `Commit` a la estación origen.

### 7.4 Mensajes que envía

**Hacia estaciones (TCP):** `Prepare { txn_id, bici_id }`, `Commit { txn_id, monto }`, `Abort { txn_id }`, `RespuestaConsulta { txn_id: Option<TxnId>, timestamp_inicio: Option<SystemTime>, estacion_origen: Option<EstacionId> }`, `RespuestaTransaccionesActivas { transacciones: Vec<Transaccion> }` (en respuesta a `ConsultarTransaccionesActivas`), `BiciDevueltaEnOtraZona { bici_id, txn_id, estacion_destino }` (enviado a la estación origen al cerrar una transacción cross-zona).

### 7.5 Protocolo

TCP. Pagos expone un `TcpListener`; las estaciones se conectan a él. La conexión TCP es **full-duplex**: una vez que la estación abre la conexión hacia Pagos, ambos extremos pueden escribir en ella. Pagos usa esa misma conexión para enviar de vuelta los mensajes `Prepare`, `Commit` y `Abort` durante el flujo 2PC normal. Las estaciones no tienen un puerto dedicado para mensajes de Pagos; sin embargo, el mismo listener que atiende usuarios también acepta conexiones iniciadas por Pagos para dos casos específicos: recovery (cuando Pagos reenvía un `Commit` no confirmado y espera el `Finished` de respuesta) y notificación cross-zona (`BiciDevueltaEnOtraZona` a la estación origen). JSON delimitado por `\n`, serializado con `serde_json`. El write-ahead log se persiste en `pagos.log` (JSON lines).

### 7.6 Casos de interés

**Pagos cae después de escribir COMMIT:** al reiniciar, lee el log y encuentra la transacción en estado `COMMITTED` sin `FINISHED`. Reenvía el `Commit` a la estación, que lo procesa normalmente (la operación es idempotente).

**Pagos cae antes de escribir COMMIT:** al reiniciar, encuentra la transacción solo en estado `PREPARED`. Como no puede saber si el participante respondió `Ready`, decide `ABORT` y envía `Abort` a la estación para que revierta el slot.

**Timeout esperando Ready:** si la estación no responde en el tiempo configurado, Pagos escribe `ABORT` en el log y envía `Abort` a la estación si está accesible. Si la estación estaba offline y no recibió el `Abort`, al reconectarse leerá su log local: si encuentra una transacción en estado `READY` sin `COMMIT`, consulta a Pagos para saber si fue abortada o si debe ejecutar el Commit.

**Falla de cobro por fondos insuficientes:** si la pre-autorización falla, Pagos responde `NotReady` y la estación no libera la bici. Si el cobro real al devolver falla, la bici se registra igual como devuelta pero Pagos marca la transacción como deuda pendiente en el log. No bloquea la operación física.
 
## 8. Compilación y ejecución

El proyecto es un workspace de Cargo con cuatro miembros: `common`, `estacion`, `usuario` y `pagos`. Todos los procesos leen `config/topologia.json` desde el directorio de trabajo, por lo que deben ejecutarse desde la raíz del repositorio.

### Compilación

```bash
cargo build
```

### Ejecución

Cada proceso se lanza en una terminal separada. El orden recomendado es Pagos primero, luego las estaciones y por último los usuarios.

**1. Proceso de pagos** (instancia única, sin argumentos; al arrancar ejecuta recovery del WAL):

```bash
cargo run --bin pagos
```

**2. Procesos de estación** (uno por estación; el ID es un argumento posicional y debe existir en `topologia.json`):

```bash
cargo run --bin estacion -- 1
cargo run --bin estacion -- 2
cargo run --bin estacion -- 3
cargo run --bin estacion -- 4
cargo run --bin estacion -- 5
```

**3. Proceso de usuario** (lee comandos por stdin):

```bash
cargo run --bin usuario
```

Una vez iniciado el usuario, los comandos disponibles se imprimen al arrancar (consultar disponibilidad, alquilar y devolver).

### Archivos generados en tiempo de ejecución

Los procesos persisten estado en disco relativo al directorio de trabajo:

- `pagos.log` — write-ahead log de Pagos.
- `data/estacion_<id>_cola_offline.json` — cola de operaciones pendientes de cada estación.
- `data/estacion_<id>_bicis_en_viaje.json` — registro de bicis en viaje del líder de cada zona.
- `cache_estaciones.json` — caché local de disponibilidad del usuario.

## 9. Tests automatizados

Los tests están implementados con `#[actix::test]` y mocks de Pagos/estaciones sobre TCP. Se ejecutan con:

```bash
cargo test
```

**Estación (`estacion/tests/test.rs`):**
- `test_alquiler_exitoso_con_mock_pagos`: alquiler completo contra un Pagos simulado.
- `test_alquiler_slot_libre_rechazado` / `test_alquiler_slot_no_existe_rechazado`: validación de slots al alquilar.
- `test_devolucion_slot_ocupado_rechazado` / `test_devolucion_slot_no_existe_rechazado`: validación al devolver.
- `test_cobro_devolucion_exitoso_2pc`: cobro 2PC completo de una devolución.
- `test_election_inicia_y_llega_al_sucesor`, `test_eleccion_completa_envía_coordinator`: algoritmo Ring.
- `test_ring_salta_sucesor_caido`, `test_ring_salta_dos_nodos_caidos`: salto de nodos caídos en el anillo.
- `test_lider_original_reconecta_como_seguidor`: reconexión del líder original sin conflicto.
- `test_alquiler_aceptado_en_modo_offline`, `test_devolucion_aceptada_en_modo_offline_y_se_drena`, `test_drenado_cola_offline_cuando_pagos_vuelve`: modo offline y drenado de la cola.
- `test_devolucion_tardia_cancela_sospecha_robo`, `test_robo_confirmado_envia_cobrar_por_robo`: detección de robo con los dos timeouts.
- `test_recovery_ready_sin_commit`: recuperación de una transacción en estado READY sin COMMIT.

**Pagos (`pagos/tests/tests.rs`):**
- `test_preautorizacion_exitosa`, `test_preautorizacion_rechazada`: fase de pre-autorización.
- `test_flujo_completo_alquiler_devolucion`: flujo 2PC de punta a punta.
- `test_consultar_transaccion`, `test_consultar_transacciones_activas_filtra_zona`: índice de transacciones y filtrado por zona.
- `test_cobro_rechazado_bici_sigue_en_viaje`: cobro rechazado por fondos.
- `test_recovery_reenvio_commit`, `test_recovery_abort_prepared_sin_commit`: recuperación del WAL (reenvío de Commit y abort de PREPARED sin COMMIT).
- `test_cobrar_por_robo`: cobro del monto de seguridad tras confirmarse el robo.
- `test_cross_zona_notifica_estacion_origen`: notificación a la estación origen en devolución cross-zona.

## 10. Cambios desde la primera entrega

- **Devolución desacoplada del cobro.** En la primera entrega la devolución consultaba a Pagos, ejecutaba el cobro 2PC y recién después liberaba la bici y notificaba al líder. Ahora la estación acepta y libera la bici físicamente de inmediato, notifica al líder con `BiciDevuelta`, y dispara el cobro 2PC en paralelo. El cobro ya no bloquea la disponibilidad: un usuario que llega después puede ver la bici libre aunque el pago siga en curso (secciones 4.3 y 5.6).

- **Listener compartido para mensajes iniciados por Pagos.** Se aclaró y ajustó el protocolo de Pagos hacia la estación (sección 7.5): el mismo listener que atiende usuarios acepta conexiones iniciadas por Pagos para dos casos específicos: recovery (reenvío de un `Commit` no confirmado, implementado en `pagos/src/recovery.rs` y `estacion_client.rs`) y notificación cross-zona (`BiciDevueltaEnOtraZona`).

- **Persistencia por estación.** El estado en disco pasó a archivos por estación: `data/estacion_<id>_cola_offline.json` y `data/estacion_<id>_bicis_en_viaje.json` (módulo `estacion/src/persistencia.rs`), en lugar del archivo único `config/bicis_en_viaje.json` que se mencionaba en la primera entrega.

- **Firmas de mensajes.** Se agregó `estacion_id` a `IniciarPreAutorizacion`, `IniciarCobro` y `BiciSalio`, y `RespuestaConsulta` pasó a devolver `txn_id`, `timestamp_inicio` y `estacion_origen` como campos opcionales (secciones 5.4, 7.3 y 7.4).

- **Introducción reescrita.** Ahora presenta primero el caso normal (online) y trata el modo offline como una degradación.

- **Tests implementados.** Los casos que en la primera entrega figuraban como planeados están implementados (sección 9) y se ejecutan con `cargo test`.

- **Documentación de ejecución.** Se agregó la sección 8 con los comandos de compilación y ejecución de cada proceso.

- **Reorganización del README.** Se elimino el contenido de "Protocolo de aplicación", "Estructura del repositorio", "configuracion" y "Ausencia de deadlocks".

- **Conexiones del anillo efímeras, no persistentes** (sección 3.1): El diseño inicial planteaba conexiones TCP persistentes hacia el sucesor, con detección de caída por error de escritura sobre el socket. Durante la implementación se optó por conexiones fire-and-forget: ring_client abre una conexión nueva por cada mensaje y la cierra al terminar el envío. Esto simplifica el manejo de estado porque la estación no necesita mantener ni reconectar un socket abierto entre mensajes, y la detección de caída ocurre naturalmente en el momento del envío por falla de `connect_timeout`. El fallback al siguiente nodo vivo del anillo sigue siendo el mismo: si el sucesor no acepta la conexión, se recorre anillo_zona de forma circular hasta encontrar un nodo disponible.

- **Heartbeats enviados a toda la zona, no solo al sucesor** (sección 5.4): El diseño inicial asumía que los heartbeats viajaban por el anillo, de nodo en nodo, igual que los mensajes de elección. En la implementación, el handler `MsgEnviarHeartbeats` itera directamente sobre todos los nodos de anillo_zona y envía el heartbeat a cada seguidor en una conexión independiente. Esto es más robusto: si un nodo intermedio cae, los demás siguen recibiendo el heartbeat del líder sin depender de que el mensaje se propague a través del nodo caído. Como consecuencia, el heartbeat dejó de ser un mensaje que viaja por el anillo y pasó a ser una notificación directa del líder a cada seguidor.

- **`EstadoTxn` incluye `DeudaPendiente`** (sección 7.2): La variante `DeudaPendiente { motivo: String }` estaba mencionada en la sección 4.7 como comportamiento del sistema ante fondos insuficientes, pero no aparecía en la definición del enum en el README. Es una variante concreta del ciclo de vida de una transacción: cuando el cobro falla al procesar la cola offline (tarjeta sin fondos al momento de la reconciliación), la transacción no queda en estado Aborted ni Finalizada sino en DeudaPendiente, lo que permite distinguirla en el WAL para reconciliación externa sin ambigüedad.

- **`TipoTransaccion::Cobro` incluye `estacion_destino`** (sección 7.2): Se agregó el `campo estacion_destino: EstacionId` a la variante Cobro. Este campo es el que le permite a PagosCoordinadorActor, al recibir el Finished de la estación, determinar si la devolución fue cross-zona comparando estacion_destino con la estacion_id registrada en la transacción de pre-autorización. Sin este campo, Pagos no tendría forma de saber a qué estación origen enviar BiciDevueltaEnOtraZona en el momento correcto del protocolo, es decir, cuando el Finished confirma que el cobro ya se aplicó.

- **`PagosCoordinadorActor` incluye campos de infraestructura** (sección 7.2): La definición del README solo listaba transacciones, bicis_activas y log. El actor real tiene tres campos más: log_file: File es un handle directo al archivo WAL abierto en modo append, lo que garantiza que cada escritura al log sea síncrona y durable antes de tomar la decisión de commit o abort (a diferencia de delegar la escritura al LogActor por mensajes, donde el orden de procesamiento es asincrónico). `estacion_zona: HashMap<EstacionId, String>` y `estacion_addr: HashMap<EstacionId, SocketAddr>` son los mapas construidos desde la topología al arrancar, necesarios para resolver notificaciones cross-zona: el primero filtra ConsultarTransaccionesActivas por zona y el segundo proporciona la dirección TCP a la que enviar BiciDevueltaEnOtraZona sin tener que consultar la topología en cada mensaje.
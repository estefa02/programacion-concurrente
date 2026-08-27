use std::collections::HashMap;
use std::time::SystemTime;

use actix::Message;

use common::bici_id::BiciId;
use common::estacion_id::EstacionId;
use common::resumen_estacion::ResumenEstacion;
use common::slot_id::SlotId;
use common::tarjeta::Tarjeta;
use common::txn_id::TxnId;
use common::usuario_id::UsuarioId;

#[derive(Message)]
#[rtype(result = "RespuestaAlquiler")]
pub struct MsgLlegaUsuario {
    pub usuario_id: UsuarioId,
    pub slot_id: SlotId,
    /// Tarjeta para pre-autorizar el monto de seguridad.
    pub tarjeta: Tarjeta,
}

#[derive(Debug)]
pub struct RespuestaAlquiler {
    /// `true` si el alquiler se concretó (o quedó encolado offline).
    pub ok: bool,
    pub bici_id: Option<BiciId>,
    pub error: Option<String>,
}

#[derive(Message)]
#[rtype(result = "RespuestaDevolucion")]
pub struct MsgDevolverBici {
    pub usuario_id: UsuarioId,
    pub bici_id: BiciId,
    pub slot_id: SlotId,
    /// Momento en que el usuario retiró la bici, para calcular la duración del viaje.
    pub timestamp_salida: SystemTime,
}

#[derive(Debug)]
pub struct RespuestaDevolucion {
    /// `true` si la devolución se aceptó (o quedó encolada offline).
    pub ok: bool,
    /// Monto cobrado por el viaje. `None` mientras el cobro no se haya completado.
    pub monto: Option<f64>,
    pub error: Option<String>,
}

#[derive(Message)]
#[rtype(result = "RespuestaConsulta")]
pub struct MsgConsultaDisponibilidad {
    /// Ubicación del usuario; permite ordenar resultados por proximidad.
    pub ubicacion: (f64, f64),
}

#[derive(Debug)]
pub struct RespuestaConsulta {
    /// Vista de disponibilidad de la zona.
    /// Incluye al menos la estación local; el líder propaga el resto.
    pub vista_zona: HashMap<EstacionId, ResumenEstacion>,
}

// Mensajes del protocolo 2PC — Pagos → Estacion

/// Pagos confirma la transacción: la estación debe aplicar el cambio de slot.
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgCommit {
    pub txn_id: TxnId,
    pub monto: f64,
}

/// Pagos aborta la transacción: la estación debe revertir el slot.
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgAbort {
    pub txn_id: TxnId,
}

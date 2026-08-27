use actix::Message;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::time::SystemTime;

use crate::bici_id::BiciId;
use crate::estacion_id::EstacionId;
use crate::resumen_estacion::ResumenEstacion;
use crate::txn_id::TxnId;
use crate::usuario_id::UsuarioId;

/// Mensajes que las seguidoras envían al líder de zona.
#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[rtype(result = "()")]
#[serde(tag = "tipo")]
pub enum MensajeAlLider {
    ActualizacionLocal {
        estacion_id: EstacionId,
        resumen: ResumenEstacion,
    },
    BiciSalio {
        bici_id: BiciId,
        usuario_id: UsuarioId,
        txn_id: TxnId,
        timestamp: SystemTime,
        estacion_id: EstacionId,
    },
    BiciDevuelta {
        bici_id: BiciId,
        txn_id: TxnId,
    },
    /// Reenvía la notificación cross-zona recibida de Pagos al líder de zona origen.
    BiciDevueltaEnOtraZona {
        bici_id: BiciId,
        txn_id: TxnId,
        estacion_destino: EstacionId,
    },
}

/// Mensajes que el líder envía a las seguidoras de zona.
#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[rtype(result = "()")]
#[serde(tag = "tipo")]
pub enum MensajeDelLider {
    ActualizacionZona {
        vista: HashMap<EstacionId, ResumenEstacion>,
    },
}

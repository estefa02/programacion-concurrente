use serde::{Deserialize, Serialize};
use std::time::SystemTime;

use crate::bici_id::BiciId;
use crate::tarjeta::Tarjeta;
use crate::txn_id::TxnId;
use crate::usuario_id::UsuarioId;

/// Operación encolada mientras Pagos no estaba disponible.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OperacionPendiente {
    pub tipo: TipoOperacionPendiente,
    pub timestamp: SystemTime,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum TipoOperacionPendiente {
    /// Devolución aceptada offline; cobro pendiente de procesar con Pagos.
    /// La tarjeta no se guarda porque Pagos ya la tiene registrada en la transacción original.
    Devolucion {
        bici_id: BiciId,
        usuario_id: UsuarioId,
        timestamp_salida: SystemTime,
    },
    /// Pre-autorización de alquiler aceptada offline.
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

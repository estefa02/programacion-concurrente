use serde::{Deserialize, Serialize};
use std::time::{Duration, SystemTime};

use crate::bici_id::BiciId;
use crate::estacion_id::EstacionId;
use crate::estado_bici_en_viaje::EstadoBiciEnViaje;
use crate::txn_id::TxnId;
use crate::usuario_id::UsuarioId;

/// Bici en viaje registrada por el líder de zona para detección de robo.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BiciEnViaje {
    pub bici_id: BiciId,
    pub usuario_id: UsuarioId,
    pub txn_id: TxnId,
    pub estacion_origen: EstacionId,
    pub timestamp_salida: SystemTime,
    pub estado: EstadoBiciEnViaje,
    /// Tiempo sin devolución antes de pasar a SospechosaDeRobo (sin cobrar).
    pub timeout_alerta: Duration,
    /// Tiempo sin devolución antes de confirmar robo y cobrar monto_seguridad.
    pub timeout_robo: Duration,
}

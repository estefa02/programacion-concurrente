use common::bici_id::BiciId;
use common::estacion_id::EstacionId;
use common::tarjeta::Tarjeta;
use common::txn_id::TxnId;
use serde::{Deserialize, Serialize};
use std::time::SystemTime;

use crate::estado_txn::EstadoTxn;
use crate::tipo_transaccion::TipoTransaccion;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Transaccion {
    pub txn_id: TxnId,
    pub estado: EstadoTxn,
    pub tipo: TipoTransaccion,
    pub tarjeta: Tarjeta,
    pub monto: f64,
    pub bici_id: BiciId,
    pub estacion_id: EstacionId,
    /// Timestamp de salida de la bici; usado para calcular duración al devolver.
    pub timestamp_inicio: SystemTime,
}

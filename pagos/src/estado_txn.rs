use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum EstadoTxn {
    /// PREPARE escrito en log, esperando Ready de la estación.
    Prepared,
    /// COMMIT escrito en log, Commit enviado a la estación.
    Committed,
    Aborted,
    /// Estación confirmó con Finished.
    Finalizada,
    /// Cobro fallido al procesar la cola offline. Registrado para reconciliación externa.
    /// El sistema no toma acciones automáticas sobre esta deuda.
    DeudaPendiente {
        motivo: String,
    },
}

use serde::{Deserialize, Serialize};
use std::time::SystemTime;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum EstadoBiciEnViaje {
    EnViaje,
    /// Superó el primer timeout. Registrada en log, sin cobro todavía.
    SospechosaDeRobo {
        desde: SystemTime,
    },
    /// Superó el segundo timeout. Se cobró el monto de seguridad.
    ConfirmadaRobada,
}

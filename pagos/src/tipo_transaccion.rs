use common::estacion_id::EstacionId;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum TipoTransaccion {
    /// Congela monto_seguridad al alquilar; se libera si hay devolución normal.
    PreAutorizacion { monto_seguridad: f64 },
    /// Cobra la duración real del viaje y libera la pre-autorización.
    /// estacion_destino permite detectar si es una devolución cross-zona.
    Cobro {
        duracion_mins: u32,
        estacion_destino: EstacionId,
    },
    /// Cobra monto_seguridad tras confirmar robo (timeout_robo vencido).
    CobrarPorRobo,
}

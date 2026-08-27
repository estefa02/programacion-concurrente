use actix::Message;
use serde::{Deserialize, Serialize};

use crate::estacion_id::EstacionId;

/// Mensajes del algoritmo Ring entre estaciones de la misma zona.
#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[rtype(result = "()")]
#[serde(tag = "tipo")]
pub enum MensajeRing {
    /// Circula por el anillo acumulando IDs de nodos vivos.
    Election {
        candidatos: Vec<EstacionId>,
    },
    /// Anuncia el nuevo líder (mayor ID) y la composición del anillo activo.
    Coordinator {
        lider_id: EstacionId,
        anillo: Vec<EstacionId>,
    },
    Heartbeat {
        lider_id: EstacionId,
    },
}

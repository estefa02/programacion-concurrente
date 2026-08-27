use common::bici_id::BiciId;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum EstadoSlot {
    Libre,
    Ocupado { bici_id: BiciId },
}

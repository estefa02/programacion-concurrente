use common::slot_id::SlotId;
use serde::{Deserialize, Serialize};

use crate::estado_slot::EstadoSlot;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Slot {
    pub id: SlotId,
    pub estado: EstadoSlot,
}

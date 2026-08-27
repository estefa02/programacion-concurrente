use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Tarjeta {
    pub numero: String,
    pub limite: f64,
}

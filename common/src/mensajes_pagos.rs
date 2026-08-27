use serde::{Deserialize, Serialize};
use std::time::SystemTime;

use crate::bici_id::BiciId;
use crate::estacion_id::EstacionId;
use crate::tarjeta::Tarjeta;
use crate::txn_id::TxnId;

/// Wire format TCP: todos los mensajes que una estación puede enviar a Pagos.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "tipo")]
pub enum EntradaDeEstacion {
    IniciarPreAutorizacion {
        txn_id: TxnId,
        tarjeta: Tarjeta,
        monto_seguridad: f64,
        bici_id: BiciId,
        estacion_id: EstacionId,
        timestamp: SystemTime,
    },
    IniciarCobro {
        txn_id: TxnId,
        bici_id: BiciId,
        duracion_mins: u32,
        monto: f64,
        estacion_id: EstacionId,
    },
    ConsultarTransaccion {
        bici_id: BiciId,
    },
    ConsultarTransaccionesActivas {
        zona_id: String,
    },
    CobrarPorRobo {
        txn_id: TxnId,
    },
    Ready {
        txn_id: TxnId,
    },
    NotReady {
        txn_id: TxnId,
    },
    Finished {
        txn_id: TxnId,
    },
}

/// Wire format TCP: todos los mensajes que Pagos puede enviar a una estación.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "tipo")]
pub enum SalidaAEstacion {
    Prepare {
        txn_id: TxnId,
        bici_id: BiciId,
    },
    Commit {
        txn_id: TxnId,
        monto: f64,
    },
    Abort {
        txn_id: TxnId,
    },
    RespuestaConsulta {
        txn_id: Option<TxnId>,
        timestamp_inicio: Option<SystemTime>,
        estacion_origen: Option<EstacionId>,
    },
    RespuestaTransaccionesActivas {
        transacciones: Vec<TransaccionResumen>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransaccionResumen {
    pub txn_id: TxnId,
    pub bici_id: BiciId,
    pub estacion_id: EstacionId,
    pub timestamp_inicio: SystemTime,
}

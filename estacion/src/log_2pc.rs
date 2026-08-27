use std::collections::{HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};

use serde::{Deserialize, Serialize};

use common::bici_id::BiciId;
use common::estacion_id::EstacionId;
use common::txn_id::TxnId;

use crate::persistencia;

/// Entrada del WAL (Write-Ahead Log) local del protocolo 2PC.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "tipo")]
pub enum EntradaLog {
    Prepare {
        txn_id: TxnId,
        bici_id: BiciId,
        estacion_id: EstacionId,
    },
    /// Registra que la estación votó YES (Ready) para esta transacción.
    Ready {
        txn_id: TxnId,
    },
    Commit {
        txn_id: TxnId,
        monto: f64,
    },
    Abort {
        txn_id: TxnId,
    },
}

pub fn ruta_log(estacion_id: &EstacionId) -> String {
    format!("data/estacion_{}_2pc.log", estacion_id.0)
}

/// Escribe una entrada al log. Crea el directorio `data/` si no existe.
pub fn escribir_entrada(estacion_id: &EstacionId, entrada: &EntradaLog) {
    let ruta = ruta_log(estacion_id);
    persistencia::asegurar_dir(&ruta);
    match OpenOptions::new().create(true).append(true).open(&ruta) {
        Ok(mut file) => {
            if let Ok(json) = serde_json::to_string(entrada) {
                let _ = writeln!(file, "{json}");
                let _ = file.flush();
            }
        }
        Err(e) => eprintln!("[log_2pc] Error al escribir en {}: {}", ruta, e),
    }
}

/// Lee todas las entradas del log. Devuelve vacío si el archivo no existe.
pub fn leer_log(estacion_id: &EstacionId) -> Vec<EntradaLog> {
    let ruta = ruta_log(estacion_id);
    let file = match File::open(&ruta) {
        Ok(f) => f,
        Err(_) => return Vec::new(),
    };
    BufReader::new(file)
        .lines()
        .map_while(Result::ok)
        .filter_map(|line| serde_json::from_str::<EntradaLog>(&line).ok())
        .collect()
}

/// Retorna pares (txn_id, bici_id_opt) de transacciones con READY pero sin COMMIT ni ABORT.
/// Son candidatas a recovery tras un crash entre Ready y la decisión del coordinador.
pub fn txns_sin_resolver(log: &[EntradaLog]) -> Vec<(TxnId, Option<BiciId>)> {
    let mut bici_por_txn: HashMap<String, BiciId> = HashMap::new();
    let mut con_ready: HashSet<String> = HashSet::new();
    let mut resueltas: HashSet<String> = HashSet::new();

    for entrada in log {
        match entrada {
            EntradaLog::Prepare {
                txn_id, bici_id, ..
            } => {
                bici_por_txn.insert(txn_id.0.clone(), bici_id.clone());
            }
            EntradaLog::Ready { txn_id } => {
                con_ready.insert(txn_id.0.clone());
            }
            EntradaLog::Commit { txn_id, .. } | EntradaLog::Abort { txn_id } => {
                resueltas.insert(txn_id.0.clone());
            }
        }
    }

    con_ready
        .into_iter()
        .filter(|id| !resueltas.contains(id))
        .map(|id| (TxnId(id.clone()), bici_por_txn.get(&id).cloned()))
        .collect()
}

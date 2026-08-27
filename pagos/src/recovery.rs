use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::time::Duration;

use common::estacion_id::EstacionId;
use common::mensajes_pagos::{EntradaDeEstacion, SalidaAEstacion};
use common::txn_id::TxnId;

use crate::estacion_client;
use crate::log_actor::{EntradaLog, LogActor};

struct TxnRecovery {
    estacion_id: EstacionId,
    monto: f64,
    fase: FaseRecovery,
}

enum FaseRecovery {
    Prepared,
    Committed,
    Aborted,
    Finished,
}

/// Lee el WAL y toma las acciones de recovery necesarias:
/// - COMMITTED sin FINISHED → reenvía Commit a la estación.
/// - PREPARED sin COMMIT ni ABORT → escribe ABORT en el log y envía Abort (best-effort).
pub fn realizar_recovery(log_path: &str, estacion_addr: &HashMap<EstacionId, SocketAddr>) {
    let entradas = LogActor::leer(&PathBuf::from(log_path));
    if entradas.is_empty() {
        return;
    }

    // Reconstruir el estado final de cada transacción procesando el log en orden.
    // Una misma txn_id puede tener dos pares Prepare→Commit→Finished (pre-auth y cobro);
    // cada nuevo Prepare sobreescribe estacion_id para que apunte a la última fase activa.
    let mut estado: HashMap<TxnId, TxnRecovery> = HashMap::new();

    for entrada in &entradas {
        match entrada {
            EntradaLog::Prepare {
                txn_id,
                estacion_id,
            } => {
                let txn = estado.entry(txn_id.clone()).or_insert(TxnRecovery {
                    estacion_id: estacion_id.clone(),
                    monto: 0.0,
                    fase: FaseRecovery::Prepared,
                });
                txn.estacion_id = estacion_id.clone();
                txn.fase = FaseRecovery::Prepared;
            }
            EntradaLog::Commit { txn_id, monto } => {
                if let Some(txn) = estado.get_mut(txn_id) {
                    txn.monto = *monto;
                    txn.fase = FaseRecovery::Committed;
                }
            }
            EntradaLog::Abort { txn_id } => {
                if let Some(txn) = estado.get_mut(txn_id) {
                    txn.fase = FaseRecovery::Aborted;
                }
            }
            EntradaLog::Finished { txn_id } => {
                if let Some(txn) = estado.get_mut(txn_id) {
                    txn.fase = FaseRecovery::Finished;
                }
            }
        }
    }

    for (txn_id, txn) in &estado {
        match txn.fase {
            FaseRecovery::Committed => {
                // Pagos cayó después de escribir COMMIT pero antes de que la estación
                // confirmara con Finished. Reenviar el Commit (operación idempotente).
                println!(
                    "[pagos:recovery] COMMITTED sin FINISHED — reenviando Commit txn={}",
                    txn_id.0
                );
                if let Some(&addr) = estacion_addr.get(&txn.estacion_id) {
                    let commit = SalidaAEstacion::Commit {
                        txn_id: txn_id.clone(),
                        monto: txn.monto,
                    };
                    if enviar_commit_y_esperar_finished(addr, &commit) {
                        let finished = EntradaLog::Finished {
                            txn_id: txn_id.clone(),
                        };
                        if let Ok(json) = serde_json::to_string(&finished) {
                            if let Ok(mut file) = OpenOptions::new().append(true).open(log_path) {
                                let _ = writeln!(file, "{}", json);
                                let _ = file.flush();
                            }
                        }
                        println!("[pagos:recovery] Finished registrado para txn={}", txn_id.0);
                    }
                } else {
                    eprintln!(
                        "[pagos:recovery] Dirección desconocida para estacion {}",
                        txn.estacion_id.0
                    );
                }
            }
            FaseRecovery::Prepared => {
                // Pagos cayó después de escribir PREPARE pero sin llegar a COMMIT.
                // No se sabe si la estación respondió Ready: decidir ABORT.
                println!(
                    "[pagos:recovery] PREPARED sin COMMIT — abortando txn={}",
                    txn_id.0
                );
                let abort = EntradaLog::Abort {
                    txn_id: txn_id.clone(),
                };
                if let Ok(json) = serde_json::to_string(&abort) {
                    if let Ok(mut file) = OpenOptions::new().append(true).open(log_path) {
                        let _ = writeln!(file, "{}", json);
                        let _ = file.flush();
                    }
                }
                if let Some(&addr) = estacion_addr.get(&txn.estacion_id) {
                    estacion_client::enviar_a_estacion(
                        addr,
                        &SalidaAEstacion::Abort {
                            txn_id: txn_id.clone(),
                        },
                    );
                }
            }
            FaseRecovery::Aborted | FaseRecovery::Finished => {}
        }
    }
}

/// Envía un Commit a la estación y espera la confirmación Finished.
/// Retorna true si la estación respondió Finished (se puede escribir en WAL).
fn enviar_commit_y_esperar_finished(addr: SocketAddr, msg: &SalidaAEstacion) -> bool {
    let stream = match TcpStream::connect(addr) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("[pagos:recovery] No se pudo conectar a {}: {}", addr, e);
            return false;
        }
    };
    let clone = match stream.try_clone() {
        Ok(c) => c,
        Err(_) => return false,
    };
    let mut writer = stream;
    let mut reader = BufReader::new(clone);

    if let Ok(json) = serde_json::to_string(msg) {
        if writeln!(writer, "{}", json).is_err() {
            return false;
        }
    }

    reader
        .get_ref()
        .set_read_timeout(Some(Duration::from_secs(5)))
        .ok();
    let mut line = String::new();
    if reader.read_line(&mut line).is_ok() {
        if let Ok(EntradaDeEstacion::Finished { .. }) = serde_json::from_str(line.trim()) {
            return true;
        }
    }
    false
}

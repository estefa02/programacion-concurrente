use actix::{Actor, Context, Handler, Message};
use common::estacion_id::EstacionId;
use common::txn_id::TxnId;
use serde::{Deserialize, Serialize};
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;

/// Entradas del write-ahead log. Se persisten antes de cada decisión 2PC.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "accion")]
pub enum EntradaLog {
    /// PREPARE escrito antes de enviar Prepare a la estación.
    /// estacion_id permite al recovery saber a quién reenviar Commit o Abort.
    Prepare {
        txn_id: TxnId,
        estacion_id: EstacionId,
    },
    Commit {
        txn_id: TxnId,
        monto: f64,
    },
    Abort {
        txn_id: TxnId,
    },
    Finished {
        txn_id: TxnId,
    },
}

/// Lee el log completo desde disco (usado para recovery al arrancar).
#[derive(Message)]
#[rtype(result = "Vec<EntradaLog>")]
pub struct MsgLeerLog;

/// Actor de persistencia. Solo lee el WAL para recovery; el coordinador escribe directamente.
pub struct LogActor {
    pub path: PathBuf,
}

impl LogActor {
    pub fn new(path: PathBuf) -> Self {
        Self { path }
    }

    /// Lee el log sincrónicamente. Usable tanto desde el actor como desde main para recovery.
    pub fn leer(path: &PathBuf) -> Vec<EntradaLog> {
        let file = match File::open(path) {
            Ok(f) => f,
            Err(_) => return vec![],
        };
        BufReader::new(file)
            .lines()
            .map_while(Result::ok)
            .filter(|l| !l.trim().is_empty())
            .filter_map(|l| serde_json::from_str(&l).ok())
            .collect()
    }
}

impl Actor for LogActor {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Context<Self>) {
        println!("[pagos] LogActor listo — WAL: {:?}", self.path);
    }
}

impl Handler<MsgLeerLog> for LogActor {
    type Result = Vec<EntradaLog>;

    fn handle(&mut self, _msg: MsgLeerLog, _ctx: &mut Context<Self>) -> Vec<EntradaLog> {
        LogActor::leer(&self.path)
    }
}

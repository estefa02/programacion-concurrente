use std::io::{BufRead, BufReader};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

use actix::Addr;

use crate::pagos_coordinador_actor::{MsgProcesar, PagosCoordinadorActor};
use common::mensajes_pagos::EntradaDeEstacion;

pub struct TcpServer {
    addr: SocketAddr,
    actor: Addr<PagosCoordinadorActor>,
}

impl TcpServer {
    pub fn new(addr: SocketAddr, actor: Addr<PagosCoordinadorActor>) -> Self {
        Self { addr, actor }
    }

    /// Escucha conexiones entrantes indefinidamente; cada una en su propio thread.
    pub fn run(&self) {
        let listener = TcpListener::bind(self.addr)
            .unwrap_or_else(|e| panic!("[pagos] No se pudo bindear {}: {}", self.addr, e));
        println!("[pagos] Escuchando en {}", self.addr);

        for stream in listener.incoming() {
            match stream {
                Ok(s) => {
                    let actor = self.actor.clone();
                    std::thread::spawn(move || {
                        if let Err(e) = handle_connection(s, actor) {
                            eprintln!("[pagos] Error en conexión: {}", e);
                        }
                    });
                }
                Err(e) => eprintln!("[pagos] Error aceptando conexión: {}", e),
            }
        }
    }
}

/// Maneja una conexión de estación. El loop lee mensajes hasta EOF; el actor
/// escribe respuestas sobre el mismo stream (protocolo full-duplex).
///
/// Una misma conexión puede llevar un intercambio 2PC completo:
///   IniciarPreAutorizacion → [Prepare] → Ready/NotReady → [Commit/Abort] → Finished
fn handle_connection(stream: TcpStream, actor: Addr<PagosCoordinadorActor>) -> std::io::Result<()> {
    let reader = BufReader::new(stream.try_clone()?);
    let writer = Arc::new(Mutex::new(stream));

    for line in reader.lines() {
        let line = line?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }

        let entrada: EntradaDeEstacion = match serde_json::from_str(trimmed) {
            Ok(m) => m,
            Err(e) => {
                eprintln!("[pagos] JSON inválido: {} — línea: {}", e, trimmed);
                continue;
            }
        };

        futures::executor::block_on(actor.send(MsgProcesar {
            entrada,
            writer: writer.clone(),
        }))
        .ok();
    }
    Ok(())
}

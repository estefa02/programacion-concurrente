use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use actix::Actor;
use common::bici_id::BiciId;
use common::estacion_id::EstacionId;
use common::tarjeta::Tarjeta;
use common::txn_id::TxnId;

use common::mensajes_lider::MensajeAlLider;
use common::mensajes_pagos::{EntradaDeEstacion, SalidaAEstacion};
use pagos::log_actor::{EntradaLog, LogActor};
use pagos::pagos_coordinador_actor::{MsgProcesar, PagosCoordinadorActor};
use pagos::recovery::realizar_recovery;
use serde::de::DeserializeOwned;

// ──────────────────────────── helpers ────────────────────────────

/// Crea un par de streams TCP en loopback.
/// El actor escribe en `writer` (server-side); el test lee desde el stream retornado.
fn tcp_par() -> (TcpStream, Arc<Mutex<TcpStream>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let cliente = TcpStream::connect(addr).unwrap();
    let (servidor, _) = listener.accept().unwrap();
    // Timeout para que los tests fallen rápido si el actor no responde.
    cliente
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    (cliente, Arc::new(Mutex::new(servidor)))
}

/// Lee una línea JSON del stream y la deserializa.
fn leer(reader: &mut BufReader<TcpStream>) -> SalidaAEstacion {
    let mut line = String::new();
    reader
        .read_line(&mut line)
        .expect("timeout esperando respuesta del actor");
    serde_json::from_str(line.trim()).expect("JSON de respuesta inválido")
}

fn crear_actor(log_path: &str) -> actix::Addr<PagosCoordinadorActor> {
    crear_actor_con_zona(log_path, HashMap::new())
}

fn crear_actor_con_zona(
    log_path: &str,
    zona: HashMap<EstacionId, String>,
) -> actix::Addr<PagosCoordinadorActor> {
    crear_actor_con_zona_y_addr(log_path, zona, HashMap::new())
}

fn crear_actor_con_zona_y_addr(
    log_path: &str,
    zona: HashMap<EstacionId, String>,
    addr: HashMap<EstacionId, SocketAddr>,
) -> actix::Addr<PagosCoordinadorActor> {
    std::fs::remove_file(log_path).ok();
    let log_actor = LogActor::new(PathBuf::from(log_path)).start();
    PagosCoordinadorActor::new(log_actor, log_path, zona, addr).start()
}

/// Lee un único mensaje de un listener TCP sin bloquear indefinidamente.
fn leer_de_listener<T: DeserializeOwned>(listener: &TcpListener, timeout: Duration) -> Option<T> {
    listener.set_nonblocking(true).ok();
    let deadline = std::time::Instant::now() + timeout;
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                let mut reader = BufReader::new(stream);
                let mut line = String::new();
                reader.read_line(&mut line).ok()?;
                return serde_json::from_str(line.trim()).ok();
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                if std::time::Instant::now() >= deadline {
                    return None;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(_) => return None,
        }
    }
}

fn tarjeta() -> Tarjeta {
    Tarjeta {
        numero: "4242-4242-4242-4242".into(),
        limite: 50_000.0,
    }
}

fn pre_auth(
    txn_id: &str,
    bici_id: &str,
    estacion_id: u32,
    writer: Arc<Mutex<TcpStream>>,
) -> MsgProcesar {
    MsgProcesar {
        entrada: EntradaDeEstacion::IniciarPreAutorizacion {
            txn_id: TxnId(txn_id.into()),
            tarjeta: tarjeta(),
            monto_seguridad: 5_000.0,
            bici_id: BiciId(bici_id.into()),
            estacion_id: EstacionId(estacion_id),
            timestamp: SystemTime::now(),
        },
        writer,
    }
}

// ──────────────────────────── tests ────────────────────────────

/// Pre-autorización exitosa: IniciarPreAutorizacion → Prepare → Ready → Commit → Finished.
/// Verifica respuestas correctas y las 3 entradas WAL en orden.
#[actix::test]
async fn test_preautorizacion_exitosa() {
    let log_path = "/tmp/pagos_test_preauth_ok.log";
    let actor = crear_actor(log_path);
    let (cliente, writer) = tcp_par();
    let mut reader = BufReader::new(cliente);

    actor
        .send(pre_auth("txn-001", "B-1-0", 1, writer.clone()))
        .await
        .unwrap();

    match leer(&mut reader) {
        SalidaAEstacion::Prepare { txn_id, bici_id } => {
            assert_eq!(txn_id.0, "txn-001");
            assert_eq!(bici_id.0, "B-1-0");
        }
        r => panic!("esperaba Prepare, obtuve {:?}", r),
    }

    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::Ready {
                txn_id: TxnId("txn-001".into()),
            },
            writer: writer.clone(),
        })
        .await
        .unwrap();

    match leer(&mut reader) {
        SalidaAEstacion::Commit { txn_id, monto } => {
            assert_eq!(txn_id.0, "txn-001");
            assert_eq!(monto, 5_000.0);
        }
        r => panic!("esperaba Commit, obtuve {:?}", r),
    }

    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::Finished {
                txn_id: TxnId("txn-001".into()),
            },
            writer,
        })
        .await
        .unwrap();

    let wal = LogActor::leer(&PathBuf::from(log_path));
    assert_eq!(wal.len(), 3, "WAL debe tener Prepare + Commit + Finished");
    assert!(matches!(wal[0], EntradaLog::Prepare { .. }));
    assert!(matches!(wal[1], EntradaLog::Commit { .. }));
    assert!(matches!(wal[2], EntradaLog::Finished { .. }));

    std::fs::remove_file(log_path).ok();
}

/// Pre-autorización rechazada (tarjeta sin fondos): Prepare → NotReady → Abort.
/// La bici debe salir de bicis_activas y el WAL debe tener Prepare + Abort.
#[actix::test]
async fn test_preautorizacion_rechazada() {
    let log_path = "/tmp/pagos_test_preauth_nok.log";
    let actor = crear_actor(log_path);
    let (cliente, writer) = tcp_par();
    let mut reader = BufReader::new(cliente);

    actor
        .send(pre_auth("txn-002", "B-1-1", 1, writer.clone()))
        .await
        .unwrap();

    assert!(matches!(leer(&mut reader), SalidaAEstacion::Prepare { .. }));

    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::NotReady {
                txn_id: TxnId("txn-002".into()),
            },
            writer: writer.clone(),
        })
        .await
        .unwrap();

    assert!(matches!(leer(&mut reader), SalidaAEstacion::Abort { .. }));

    // La bici no debe estar en bicis_activas: ConsultarTransaccion devuelve None.
    let (cliente2, writer2) = tcp_par();
    let mut reader2 = BufReader::new(cliente2);
    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::ConsultarTransaccion {
                bici_id: BiciId("B-1-1".into()),
            },
            writer: writer2,
        })
        .await
        .unwrap();

    match leer(&mut reader2) {
        SalidaAEstacion::RespuestaConsulta { txn_id, .. } => {
            assert!(
                txn_id.is_none(),
                "bici no debe existir en bicis_activas tras pre-auth rechazada"
            );
        }
        r => panic!("esperaba RespuestaConsulta, obtuve {:?}", r),
    }

    let wal = LogActor::leer(&PathBuf::from(log_path));
    assert_eq!(wal.len(), 2);
    assert!(matches!(wal[0], EntradaLog::Prepare { .. }));
    assert!(matches!(wal[1], EntradaLog::Abort { .. }));

    std::fs::remove_file(log_path).ok();
}

/// ConsultarTransaccion devuelve txn_id y timestamp correcto para bici activa,
/// y None para una bici desconocida.
#[actix::test]
async fn test_consultar_transaccion() {
    let log_path = "/tmp/pagos_test_consultar.log";
    let actor = crear_actor(log_path);
    let (_, writer_sink) = tcp_par(); // writer desechado; solo registramos la pre-auth

    let ts = SystemTime::now();
    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::IniciarPreAutorizacion {
                txn_id: TxnId("txn-003".into()),
                tarjeta: tarjeta(),
                monto_seguridad: 5_000.0,
                bici_id: BiciId("B-2-0".into()),
                estacion_id: EstacionId(2),
                timestamp: ts,
            },
            writer: writer_sink,
        })
        .await
        .unwrap();

    let (cliente, writer_q) = tcp_par();
    let mut reader = BufReader::new(cliente);

    // Bici registrada → respuesta con datos
    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::ConsultarTransaccion {
                bici_id: BiciId("B-2-0".into()),
            },
            writer: writer_q.clone(),
        })
        .await
        .unwrap();

    match leer(&mut reader) {
        SalidaAEstacion::RespuestaConsulta {
            txn_id,
            timestamp_inicio,
            estacion_origen,
        } => {
            assert_eq!(txn_id.unwrap().0, "txn-003");
            assert!(timestamp_inicio.is_some());
            assert_eq!(estacion_origen.unwrap().0, 2);
        }
        r => panic!("esperaba RespuestaConsulta con datos, obtuve {:?}", r),
    }

    // Bici inexistente → todos los campos None
    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::ConsultarTransaccion {
                bici_id: BiciId("B-99-99".into()),
            },
            writer: writer_q,
        })
        .await
        .unwrap();

    match leer(&mut reader) {
        SalidaAEstacion::RespuestaConsulta {
            txn_id,
            timestamp_inicio,
            estacion_origen,
        } => {
            assert!(txn_id.is_none());
            assert!(timestamp_inicio.is_none());
            assert!(estacion_origen.is_none());
        }
        r => panic!("esperaba RespuestaConsulta vacía, obtuve {:?}", r),
    }

    std::fs::remove_file(log_path).ok();
}

/// Ciclo completo alquiler + devolución:
/// pre-auth → Commit → Finished → IniciarCobro → Commit → Finished.
/// Verifica que el monto del cobro es el real (no el de seguridad) y
/// que la bici sale de bicis_activas al terminar el cobro.
#[actix::test]
async fn test_flujo_completo_alquiler_devolucion() {
    let log_path = "/tmp/pagos_test_flujo.log";
    let actor = crear_actor(log_path);
    let (cliente, writer) = tcp_par();
    let mut reader = BufReader::new(cliente);

    let txn = TxnId("txn-004".into());
    let bici = BiciId("B-3-0".into());

    // ── Pre-autorización ──
    actor
        .send(pre_auth("txn-004", "B-3-0", 3, writer.clone()))
        .await
        .unwrap();
    assert!(matches!(leer(&mut reader), SalidaAEstacion::Prepare { .. }));

    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::Ready {
                txn_id: txn.clone(),
            },
            writer: writer.clone(),
        })
        .await
        .unwrap();
    assert!(matches!(leer(&mut reader), SalidaAEstacion::Commit { .. }));

    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::Finished {
                txn_id: txn.clone(),
            },
            writer: writer.clone(),
        })
        .await
        .unwrap();
    // Bici sigue en bicis_activas (está en viaje)

    // ── Cobro (devolución en la misma zona) ──
    // IniciarCobro reutiliza el mismo txn_id que la pre-auth.
    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::IniciarCobro {
                txn_id: txn.clone(),
                bici_id: bici.clone(),
                duracion_mins: 45,
                monto: 225.0,
                estacion_id: EstacionId(3),
            },
            writer: writer.clone(),
        })
        .await
        .unwrap();

    match leer(&mut reader) {
        SalidaAEstacion::Prepare { txn_id, bici_id } => {
            assert_eq!(txn_id.0, "txn-004");
            assert_eq!(bici_id.0, "B-3-0");
        }
        r => panic!("esperaba Prepare del cobro, obtuve {:?}", r),
    }

    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::Ready {
                txn_id: txn.clone(),
            },
            writer: writer.clone(),
        })
        .await
        .unwrap();

    match leer(&mut reader) {
        SalidaAEstacion::Commit { txn_id, monto } => {
            assert_eq!(txn_id.0, "txn-004");
            assert_eq!(
                monto, 225.0,
                "el Commit debe llevar el monto real del viaje"
            );
        }
        r => panic!("esperaba Commit del cobro, obtuve {:?}", r),
    }

    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::Finished { txn_id: txn },
            writer,
        })
        .await
        .unwrap();

    // Tras el cobro completo, ConsultarTransaccion debe devolver None.
    let (cliente2, writer2) = tcp_par();
    let mut reader2 = BufReader::new(cliente2);
    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::ConsultarTransaccion { bici_id: bici },
            writer: writer2,
        })
        .await
        .unwrap();

    match leer(&mut reader2) {
        SalidaAEstacion::RespuestaConsulta { txn_id, .. } => {
            assert!(
                txn_id.is_none(),
                "la bici no debe estar en bicis_activas después del cobro"
            );
        }
        r => panic!("esperaba RespuestaConsulta vacía, obtuve {:?}", r),
    }

    // 6 entradas WAL: Prepare+Commit+Finished x2 (pre-auth + cobro)
    let wal = LogActor::leer(&PathBuf::from(log_path));
    assert_eq!(
        wal.len(),
        6,
        "debe haber 6 entradas WAL para el ciclo completo"
    );

    std::fs::remove_file(log_path).ok();
}

/// ConsultarTransaccionesActivas filtra por zona_id y solo retorna
/// pre-auths activas (no abortadas ni finalizadas).
#[actix::test]
async fn test_consultar_transacciones_activas_filtra_zona() {
    let log_path = "/tmp/pagos_test_activas.log";

    let mut zona = HashMap::new();
    zona.insert(EstacionId(1), "palermo".to_string());
    zona.insert(EstacionId(2), "belgrano".to_string());
    let actor = crear_actor_con_zona(log_path, zona);

    let (_, sink) = tcp_par();

    // Una pre-auth en palermo (estacion 1)
    actor
        .send(pre_auth("txn-p01", "B-1-0", 1, sink.clone()))
        .await
        .unwrap();

    // Una pre-auth en belgrano (estacion 2)
    actor
        .send(pre_auth("txn-b01", "B-2-0", 2, sink.clone()))
        .await
        .unwrap();

    // Una pre-auth en palermo que aborta → no debe aparecer
    actor
        .send(pre_auth("txn-p02", "B-1-1", 1, sink.clone()))
        .await
        .unwrap();
    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::NotReady {
                txn_id: TxnId("txn-p02".into()),
            },
            writer: sink.clone(),
        })
        .await
        .unwrap();

    // Consultar solo palermo
    let (cliente, writer_q) = tcp_par();
    let mut reader = BufReader::new(cliente);
    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::ConsultarTransaccionesActivas {
                zona_id: "palermo".into(),
            },
            writer: writer_q,
        })
        .await
        .unwrap();

    match leer(&mut reader) {
        SalidaAEstacion::RespuestaTransaccionesActivas { transacciones } => {
            assert_eq!(
                transacciones.len(),
                1,
                "solo txn-p01 debe estar activa en palermo"
            );
            assert_eq!(transacciones[0].txn_id.0, "txn-p01");
        }
        r => panic!("esperaba RespuestaTransaccionesActivas, obtuve {:?}", r),
    }

    std::fs::remove_file(log_path).ok();
}

/// Cobro rechazado (NotReady): la bici sigue en bicis_activas porque sigue en viaje.
/// La estación encolará el reintento en cola_offline.
#[actix::test]
async fn test_cobro_rechazado_bici_sigue_en_viaje() {
    let log_path = "/tmp/pagos_test_cobro_nok.log";
    let actor = crear_actor(log_path);
    let (cliente, writer) = tcp_par();
    let mut reader = BufReader::new(cliente);

    let txn = TxnId("txn-005".into());
    let bici = BiciId("B-5-0".into());

    // Pre-auth completa
    actor
        .send(pre_auth("txn-005", "B-5-0", 5, writer.clone()))
        .await
        .unwrap();
    assert!(matches!(leer(&mut reader), SalidaAEstacion::Prepare { .. }));

    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::Ready {
                txn_id: txn.clone(),
            },
            writer: writer.clone(),
        })
        .await
        .unwrap();
    assert!(matches!(leer(&mut reader), SalidaAEstacion::Commit { .. }));

    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::Finished {
                txn_id: txn.clone(),
            },
            writer: writer.clone(),
        })
        .await
        .unwrap();

    // Cobro → falla
    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::IniciarCobro {
                txn_id: txn.clone(),
                bici_id: bici.clone(),
                duracion_mins: 20,
                monto: 100.0,
                estacion_id: EstacionId(5),
            },
            writer: writer.clone(),
        })
        .await
        .unwrap();
    assert!(matches!(leer(&mut reader), SalidaAEstacion::Prepare { .. }));

    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::NotReady {
                txn_id: txn.clone(),
            },
            writer: writer.clone(),
        })
        .await
        .unwrap();
    assert!(matches!(leer(&mut reader), SalidaAEstacion::Abort { .. }));

    // La bici debe seguir en bicis_activas (el cobro falló, sigue en viaje).
    let (cliente2, writer2) = tcp_par();
    let mut reader2 = BufReader::new(cliente2);
    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::ConsultarTransaccion { bici_id: bici },
            writer: writer2,
        })
        .await
        .unwrap();

    match leer(&mut reader2) {
        SalidaAEstacion::RespuestaConsulta { txn_id, .. } => {
            assert!(
                txn_id.is_some(),
                "la bici debe seguir en bicis_activas cuando el cobro es rechazado"
            );
        }
        r => panic!("esperaba RespuestaConsulta, obtuve {:?}", r),
    }

    std::fs::remove_file(log_path).ok();
}

/// Recovery tras caída de Pagos después de escribir COMMIT (sin FINISHED):
/// al llamar realizar_recovery con ese WAL, debe reenviar el Commit a la estación.
#[actix::test]
async fn test_recovery_reenvio_commit() {
    let log_path = "/tmp/pagos_test_recovery_commit.log";

    // Simular WAL de Pagos que cayó justo después de escribir COMMIT.
    {
        let mut f = std::fs::File::create(log_path).unwrap();
        let prepare = EntradaLog::Prepare {
            txn_id: TxnId("txn-R1".into()),
            estacion_id: EstacionId(42),
        };
        let commit = EntradaLog::Commit {
            txn_id: TxnId("txn-R1".into()),
            monto: 5_000.0,
        };
        writeln!(f, "{}", serde_json::to_string(&prepare).unwrap()).unwrap();
        writeln!(f, "{}", serde_json::to_string(&commit).unwrap()).unwrap();
    }

    // Mock de la estación 42: escuchar en puerto aleatorio.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mock_addr: SocketAddr = listener.local_addr().unwrap();
    listener.set_nonblocking(false).unwrap();

    let mut addr_map: HashMap<EstacionId, SocketAddr> = HashMap::new();
    addr_map.insert(EstacionId(42), mock_addr);

    // Lanzar recovery en thread separado; conecta a la estación mock y envía Commit.
    let addr_map_clone = addr_map.clone();
    let log_path_str = log_path.to_string();
    std::thread::spawn(move || {
        realizar_recovery(&log_path_str, &addr_map_clone);
    });

    // Aceptar la conexión que recovery abre hacia la estación mock.
    let (conn, _) = listener.accept().unwrap();
    conn.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    let mut reader = BufReader::new(conn);

    let mut line = String::new();
    reader
        .read_line(&mut line)
        .expect("recovery no envió nada (timeout)");

    let msg: SalidaAEstacion =
        serde_json::from_str(line.trim()).expect("JSON de recovery inválido");

    match msg {
        SalidaAEstacion::Commit { txn_id, monto } => {
            assert_eq!(txn_id.0, "txn-R1", "txn_id del Commit reenviado incorrecto");
            assert_eq!(monto, 5_000.0, "monto del Commit reenviado incorrecto");
        }
        r => panic!("recovery debe enviar Commit, obtuve {:?}", r),
    }

    std::fs::remove_file(log_path).ok();
}

// ─── Recovery: PREPARED sin COMMIT → decide ABORT ────────────────────────────

/// Recovery: WAL con solo PREPARE (sin COMMIT ni ABORT) → escribe ABORT en WAL y envía Abort.
/// Cubre el caso del README: "Pagos cae antes de escribir COMMIT → decide ABORT".
#[actix::test]
async fn test_recovery_abort_prepared_sin_commit() {
    let log_path = "/tmp/pagos_test_recovery_abort.log";

    // Simular WAL con solo PREPARE (Pagos cayó antes de recibir Ready).
    {
        let mut f = std::fs::File::create(log_path).unwrap();
        let prepare = EntradaLog::Prepare {
            txn_id: TxnId("txn-ABORT-1".into()),
            estacion_id: EstacionId(43),
        };
        writeln!(f, "{}", serde_json::to_string(&prepare).unwrap()).unwrap();
    }

    // Mock de la estación 43: espera recibir Abort.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mock_addr: SocketAddr = listener.local_addr().unwrap();

    let mut addr_map: HashMap<EstacionId, SocketAddr> = HashMap::new();
    addr_map.insert(EstacionId(43), mock_addr);

    // Lanzar recovery en thread separado.
    let addr_map_clone = addr_map.clone();
    let log_path_str = log_path.to_string();
    std::thread::spawn(move || {
        realizar_recovery(&log_path_str, &addr_map_clone);
    });

    // Recovery envía Abort a la estación (best-effort, sin esperar respuesta).
    let msg = leer_de_listener::<SalidaAEstacion>(&listener, Duration::from_secs(2));
    assert!(
        matches!(msg, Some(SalidaAEstacion::Abort { .. })),
        "recovery debe enviar Abort cuando WAL tiene solo PREPARE, obtuvo: {:?}",
        msg
    );

    // Dar tiempo al recovery para completar la escritura al WAL.
    std::thread::sleep(Duration::from_millis(100));

    // El WAL debe tener PREPARE + ABORT.
    let wal = LogActor::leer(&PathBuf::from(log_path));
    assert_eq!(wal.len(), 2, "WAL debe tener Prepare + Abort");
    assert!(matches!(wal[0], EntradaLog::Prepare { .. }));
    assert!(matches!(wal[1], EntradaLog::Abort { .. }));

    std::fs::remove_file(log_path).ok();
}

// ─── CobrarPorRobo ───────────────────────────────────────────────────────────

/// El líder confirma robo: Pagos cobra el monto_seguridad y limpia bicis_activas.
/// Verifica el flujo: CobrarPorRobo → Commit(monto_seguridad) → Finished → bici eliminada.
#[actix::test]
async fn test_cobrar_por_robo() {
    let log_path = "/tmp/pagos_test_cobrar_robo.log";
    let actor = crear_actor(log_path);
    let (cliente, writer) = tcp_par();
    let mut reader = BufReader::new(cliente);

    let txn = TxnId("txn-ROBO-1".into());
    let bici = BiciId("B-ROBO-0".into());

    // Pre-auth completa (la bici queda en bicis_activas en viaje).
    actor
        .send(pre_auth("txn-ROBO-1", "B-ROBO-0", 1, writer.clone()))
        .await
        .unwrap();
    assert!(matches!(leer(&mut reader), SalidaAEstacion::Prepare { .. }));
    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::Ready {
                txn_id: txn.clone(),
            },
            writer: writer.clone(),
        })
        .await
        .unwrap();
    match leer(&mut reader) {
        SalidaAEstacion::Commit { monto, .. } => {
            assert_eq!(
                monto, 5_000.0,
                "Commit de pre-auth debe ser monto_seguridad"
            );
        }
        r => panic!("esperaba Commit de pre-auth, obtuve {:?}", r),
    }
    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::Finished {
                txn_id: txn.clone(),
            },
            writer: writer.clone(),
        })
        .await
        .unwrap();

    // CobrarPorRobo: Pagos cobra el monto de seguridad (la bici nunca fue devuelta).
    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::CobrarPorRobo {
                txn_id: txn.clone(),
            },
            writer: writer.clone(),
        })
        .await
        .unwrap();

    match leer(&mut reader) {
        SalidaAEstacion::Commit { txn_id, monto } => {
            assert_eq!(txn_id.0, "txn-ROBO-1");
            assert_eq!(monto, 5_000.0, "CobrarPorRobo debe cobrar monto_seguridad");
        }
        r => panic!("esperaba Commit tras CobrarPorRobo, obtuve {:?}", r),
    }

    // Finished: confirma el cobro.
    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::Finished { txn_id: txn },
            writer: writer.clone(),
        })
        .await
        .unwrap();

    // La bici debe haber salido de bicis_activas.
    let (cliente2, writer2) = tcp_par();
    let mut reader2 = BufReader::new(cliente2);
    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::ConsultarTransaccion { bici_id: bici },
            writer: writer2,
        })
        .await
        .unwrap();

    match leer(&mut reader2) {
        SalidaAEstacion::RespuestaConsulta { txn_id, .. } => {
            assert!(
                txn_id.is_none(),
                "bici no debe estar en bicis_activas después del CobrarPorRobo"
            );
        }
        r => panic!("esperaba RespuestaConsulta vacía, obtuve {:?}", r),
    }

    std::fs::remove_file(log_path).ok();
}

// ─── Cross-zona: notificación a estación origen ──────────────────────────────

/// Devolución cross-zona: cuando la bici se devuelve en una zona diferente a la de origen,
/// Pagos abre una conexión nueva a la estación origen y envía BiciDevueltaEnOtraZona.
#[actix::test]
async fn test_cross_zona_notifica_estacion_origen() {
    let log_path = "/tmp/pagos_test_cross_zona.log";

    // Listener que simula la estación 1 (origen de la bici, zona palermo).
    let origen_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let origen_addr = origen_listener.local_addr().unwrap();

    let mut zona = HashMap::new();
    zona.insert(EstacionId(1), "palermo".to_string());
    zona.insert(EstacionId(2), "belgrano".to_string());

    let mut addr_map = HashMap::new();
    addr_map.insert(EstacionId(1), origen_addr);

    let actor = crear_actor_con_zona_y_addr(log_path, zona, addr_map);
    let (cliente, writer) = tcp_par();
    let mut reader = BufReader::new(cliente);

    let txn = TxnId("txn-CROSS-1".into());
    let bici = BiciId("B-1-0".into());

    // Pre-auth desde estación 1 (palermo): la bici sale de palermo.
    actor
        .send(pre_auth("txn-CROSS-1", "B-1-0", 1, writer.clone()))
        .await
        .unwrap();
    assert!(matches!(leer(&mut reader), SalidaAEstacion::Prepare { .. }));
    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::Ready {
                txn_id: txn.clone(),
            },
            writer: writer.clone(),
        })
        .await
        .unwrap();
    assert!(matches!(leer(&mut reader), SalidaAEstacion::Commit { .. }));
    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::Finished {
                txn_id: txn.clone(),
            },
            writer: writer.clone(),
        })
        .await
        .unwrap();

    // IniciarCobro desde estación 2 (belgrano): devolución en zona diferente → cross-zona.
    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::IniciarCobro {
                txn_id: txn.clone(),
                bici_id: bici.clone(),
                duracion_mins: 30,
                monto: 150.0,
                estacion_id: EstacionId(2),
            },
            writer: writer.clone(),
        })
        .await
        .unwrap();
    assert!(matches!(leer(&mut reader), SalidaAEstacion::Prepare { .. }));

    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::Ready {
                txn_id: txn.clone(),
            },
            writer: writer.clone(),
        })
        .await
        .unwrap();
    assert!(matches!(leer(&mut reader), SalidaAEstacion::Commit { .. }));

    // Lanzar el mock de estación origen en thread separado ANTES del Finished.
    // Cuando Pagos procese Finished, abrirá una conexión al listener de estación 1.
    let mock_origen = std::thread::spawn(move || {
        leer_de_listener::<MensajeAlLider>(&origen_listener, Duration::from_secs(3))
    });

    // Finished: Pagos detecta cross-zona y notifica a estación 1.
    actor
        .send(MsgProcesar {
            entrada: EntradaDeEstacion::Finished {
                txn_id: txn.clone(),
            },
            writer,
        })
        .await
        .unwrap();

    let msg = mock_origen.join().unwrap();
    match msg {
        Some(MensajeAlLider::BiciDevueltaEnOtraZona {
            bici_id,
            txn_id,
            estacion_destino,
        }) => {
            assert_eq!(
                bici_id, bici,
                "bici_id incorrecto en BiciDevueltaEnOtraZona"
            );
            assert_eq!(txn_id.0, "txn-CROSS-1");
            assert_eq!(
                estacion_destino,
                EstacionId(2),
                "estacion_destino debe ser 2 (belgrano)"
            );
        }
        otro => panic!(
            "estación origen debe recibir BiciDevueltaEnOtraZona, obtuve {:?}",
            otro
        ),
    }

    std::fs::remove_file(log_path).ok();
}

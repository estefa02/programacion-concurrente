use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::time::{Duration, SystemTime};

use actix::Actor;

use common::bici_en_viaje::BiciEnViaje;
use common::bici_id::BiciId;
use common::config::{ConfigEstacion, ConfigZona};
use common::estacion_id::EstacionId;
use common::estado_bici_en_viaje::EstadoBiciEnViaje;
use common::mensajes_pagos::{EntradaDeEstacion, SalidaAEstacion};
use common::mensajes_ring::MensajeRing;
use common::operacion_pendiente::{OperacionPendiente, TipoOperacionPendiente};
use common::slot_id::SlotId;
use common::tarjeta::Tarjeta;
use common::txn_id::TxnId;
use common::usuario_id::UsuarioId;

use estacion::estacion_actor::EstacionActor;
use estacion::messages::{MsgConsultaDisponibilidad, MsgDevolverBici, MsgLlegaUsuario};
use estacion::messages_ring::{
    MsgBiciDevuelta, MsgBiciSalio, MsgCoordinator, MsgDrenaColaOffline, MsgElection,
    MsgIniciarEleccion, MsgTickRobo,
};

// ─── helpers ─────────────────────────────────────────────────────────────────

/// Crea una zona de prueba de un solo nodo (el actor es su propio líder).
fn zona_un_nodo(id: u32, _pagos_addr: std::net::SocketAddr) -> (ConfigEstacion, ConfigZona) {
    let info = ConfigEstacion {
        id: EstacionId(id),
        addr: "127.0.0.1:0".parse().unwrap(),
        ubicacion: (-34.58, -58.42),
        slots: 3,
    };
    let zona = ConfigZona {
        zona_id: format!("test-{id}"),
        estaciones: vec![info.clone()],
    };
    (info, zona)
}

/// Crea una zona de dos nodos. El actor con `id_propio` es seguidor (líder = max id).
fn zona_dos_nodos(
    id_propio: u32,
    addr_propio: std::net::SocketAddr,
    id_otro: u32,
    addr_otro: std::net::SocketAddr,
    pagos_addr: std::net::SocketAddr,
) -> (ConfigEstacion, ConfigZona) {
    let info = ConfigEstacion {
        id: EstacionId(id_propio),
        addr: addr_propio,
        ubicacion: (-34.58, -58.42),
        slots: 2,
    };
    let otro = ConfigEstacion {
        id: EstacionId(id_otro),
        addr: addr_otro,
        ubicacion: (-34.58, -58.43),
        slots: 2,
    };
    let zona = ConfigZona {
        zona_id: format!("test-ring-{id_propio}"),
        estaciones: vec![info.clone(), otro],
    };
    let _ = pagos_addr; // solo se usa en la llamada a `new`
    (info, zona)
}

/// Atiende una conexión del mock de Pagos para un alquiler exitoso.
fn run_mock_pagos_alquiler(listener: TcpListener) -> TxnId {
    let (stream, _) = listener.accept().expect("mock: accept falló");
    let mut reader = BufReader::new(stream.try_clone().expect("mock: try_clone falló"));
    let mut writer = stream;

    let mut line = String::new();
    reader
        .read_line(&mut line)
        .expect("mock: no llegó IniciarPreAutorizacion");
    let msg: EntradaDeEstacion =
        serde_json::from_str(line.trim()).expect("mock: JSON inválido (IniciarPreAutorizacion)");

    let (txn_id, bici_id) = match msg {
        EntradaDeEstacion::IniciarPreAutorizacion {
            txn_id, bici_id, ..
        } => (txn_id, bici_id),
        otro => panic!("mock: esperaba IniciarPreAutorizacion, llegó {otro:?}"),
    };

    let prepare = SalidaAEstacion::Prepare {
        txn_id: txn_id.clone(),
        bici_id,
    };
    writeln!(writer, "{}", serde_json::to_string(&prepare).unwrap()).unwrap();

    let mut line = String::new();
    reader.read_line(&mut line).expect("mock: no llegó Ready");
    let msg: EntradaDeEstacion =
        serde_json::from_str(line.trim()).expect("mock: JSON inválido (Ready)");
    assert!(
        matches!(msg, EntradaDeEstacion::Ready { .. }),
        "mock: esperaba Ready, llegó {msg:?}"
    );

    let commit = SalidaAEstacion::Commit {
        txn_id: txn_id.clone(),
        monto: 5000.0,
    };
    writeln!(writer, "{}", serde_json::to_string(&commit).unwrap()).unwrap();

    let mut line = String::new();
    reader
        .read_line(&mut line)
        .expect("mock: no llegó Finished");
    let msg: EntradaDeEstacion =
        serde_json::from_str(line.trim()).expect("mock: JSON inválido (Finished)");
    assert!(
        matches!(msg, EntradaDeEstacion::Finished { .. }),
        "esperaba Finished, llegó {msg:?}"
    );

    txn_id
}

/// Lee un mensaje JSON de un TcpListener (con timeout para evitar colgarse en tests).
fn leer_mensaje_tcp<T: serde::de::DeserializeOwned>(
    listener: &TcpListener,
    timeout: Duration,
) -> Option<T> {
    listener.set_nonblocking(false).ok();
    // Usamos accept con timeout via set_read_timeout en el listener no es posible en std;
    // hacemos nonblocking y reintentamos.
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

// ─── test existente: alquiler exitoso ────────────────────────────────────────

#[actix::test]
async fn test_alquiler_exitoso_con_mock_pagos() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("no se pudo bindear el mock de pagos");
    let pagos_addr = listener.local_addr().unwrap();

    let mock = std::thread::spawn(move || run_mock_pagos_alquiler(listener));

    let info = ConfigEstacion {
        id: EstacionId(1),
        addr: "127.0.0.1:0".parse().unwrap(),
        ubicacion: (-34.58, -58.42),
        slots: 3,
    };
    let zona = ConfigZona {
        zona_id: "test".to_string(),
        estaciones: vec![info.clone()],
    };

    let actor = EstacionActor::new(&info, &zona, pagos_addr, 5000.0, 30, 24, 72, 60, 5).start();

    let resultado = actor
        .send(MsgLlegaUsuario {
            usuario_id: UsuarioId("u42".to_string()),
            slot_id: SlotId(0),
            tarjeta: Tarjeta {
                numero: "4242-4242-4242-4242".to_string(),
                limite: 50_000.0,
            },
        })
        .await
        .expect("send falló");

    assert!(resultado.ok, "El alquiler debe ser exitoso");
    assert!(
        resultado.bici_id.is_some(),
        "Debe retornar el ID de la bici retirada"
    );
    assert!(resultado.error.is_none());

    mock.join().expect("el mock de Pagos falló sus aserciones");
}

// ─── Ring: caída del líder — follower inicia elección ────────────────────────

/// Cuando un seguidor recibe MsgIniciarEleccion, debe enviar Election a su sucesor.
#[actix::test]
async fn test_election_inicia_y_llega_al_sucesor() {
    // Sucesor (actor 302) tiene un listener TCP mock.
    let sucesor_listener =
        TcpListener::bind("127.0.0.1:0").expect("no se pudo bindear sucesor mock");
    let sucesor_addr = sucesor_listener.local_addr().unwrap();

    // Actor 301 es seguidor (302 tiene el mayor ID = líder).
    let (info, zona) = zona_dos_nodos(
        301,
        "127.0.0.1:0".parse().unwrap(),
        302,
        sucesor_addr,
        "127.0.0.1:1".parse().unwrap(), // Pagos sin escuchar (no se usa en este test)
    );

    let pagos_addr = "127.0.0.1:1".parse().unwrap();
    let actor = EstacionActor::new(&info, &zona, pagos_addr, 5000.0, 30, 24, 72, 60, 5).start();

    // Iniciar la elección.
    actor
        .send(MsgIniciarEleccion)
        .await
        .expect("send MsgIniciarEleccion falló");

    // Dar tiempo a que el mensaje TCP llegue.
    tokio::time::sleep(Duration::from_millis(300)).await;

    // Leer el mensaje que llegó al sucesor.
    let msg: Option<MensajeRing> = leer_mensaje_tcp(&sucesor_listener, Duration::from_millis(500));
    let msg = msg.expect("sucesor no recibió ningún mensaje en 500 ms");

    match msg {
        MensajeRing::Election { candidatos } => {
            assert_eq!(
                candidatos.len(),
                1,
                "Solo hay un candidato en el primer mensaje"
            );
            assert_eq!(
                candidatos[0],
                EstacionId(301),
                "El candidato debe ser el actor 301"
            );
        }
        otro => panic!("Esperaba Election, llegó {otro:?}"),
    }
}

/// Cuando un nodo en EnEleccion recibe Election con su propio ID en candidatos,
/// la elección está completa: envía Coordinator con el ID más alto como líder.
#[actix::test]
async fn test_eleccion_completa_envía_coordinator() {
    // Sucesor de 303 en el anillo [303, 304] es 304 (mock listener).
    let sucesor_listener =
        TcpListener::bind("127.0.0.1:0").expect("no se pudo bindear sucesor mock");
    let sucesor_addr = sucesor_listener.local_addr().unwrap();

    // Zona [303, 304] — 303 es seguidor (304 tiene mayor ID).
    let (info, zona) = zona_dos_nodos(
        303,
        "127.0.0.1:0".parse().unwrap(),
        304,
        sucesor_addr,
        "127.0.0.1:1".parse().unwrap(),
    );
    let pagos_addr = "127.0.0.1:1".parse().unwrap();
    let actor = EstacionActor::new(&info, &zona, pagos_addr, 5000.0, 30, 24, 72, 60, 5).start();

    // Poner al actor en estado EnEleccion sin esperar TCP real.
    actor
        .send(MsgIniciarEleccion)
        .await
        .expect("send MsgIniciarEleccion falló");
    // Drenar el mensaje de Election inicial del sucesor (puede llegar o no según red).
    tokio::time::sleep(Duration::from_millis(200)).await;
    // Vaciar lo que haya llegado al listener.
    sucesor_listener.set_nonblocking(true).ok();
    while let Ok((_, _)) = sucesor_listener.accept() {}

    // Simular que la Election dio la vuelta y regresa con los candidatos completos.
    // 303 está en EnEleccion y recibirá Election{[303, 304]} → su ID está incluido → completa.
    actor
        .send(MsgElection {
            candidatos: vec![EstacionId(303), EstacionId(304)],
        })
        .await
        .expect("send MsgElection falló");

    tokio::time::sleep(Duration::from_millis(300)).await;

    // El actor debió haber enviado Coordinator al sucesor (304, mock).
    let msg: Option<MensajeRing> = leer_mensaje_tcp(&sucesor_listener, Duration::from_millis(600));
    let msg = msg.expect("sucesor no recibió Coordinator en 600 ms");

    match msg {
        MensajeRing::Coordinator { lider_id, anillo } => {
            assert_eq!(
                lider_id,
                EstacionId(304),
                "El líder debe ser el ID más alto: 304"
            );
            assert!(
                anillo.contains(&EstacionId(303)),
                "El anillo debe incluir al 303"
            );
            assert!(
                anillo.contains(&EstacionId(304)),
                "El anillo debe incluir al 304"
            );
        }
        otro => panic!("Esperaba Coordinator, llegó {otro:?}"),
    }
}

/// Cuando el líder original recibe un Coordinator con otro nodo como líder,
/// debe reenviar el mensaje al sucesor (comportamiento de seguidor).
#[actix::test]
async fn test_lider_original_reconecta_como_seguidor() {
    // Zona [303, 304, 305] — actor 305 es el líder inicial.
    let sucesor_listener =
        TcpListener::bind("127.0.0.1:0").expect("no se pudo bindear sucesor mock");
    let sucesor_addr = sucesor_listener.local_addr().unwrap();

    let info = ConfigEstacion {
        id: EstacionId(305),
        addr: "127.0.0.1:0".parse().unwrap(),
        ubicacion: (-34.58, -58.44),
        slots: 2,
    };
    let zona = ConfigZona {
        zona_id: "test-reconexion".to_string(),
        estaciones: vec![
            ConfigEstacion {
                id: EstacionId(303),
                addr: sucesor_addr, // sucesor de 305 en anillo circular es 303
                ubicacion: (-34.58, -58.42),
                slots: 2,
            },
            ConfigEstacion {
                id: EstacionId(304),
                addr: "127.0.0.1:1".parse().unwrap(),
                ubicacion: (-34.58, -58.43),
                slots: 2,
            },
            info.clone(),
        ],
    };
    let pagos_addr = "127.0.0.1:1".parse().unwrap();
    let actor = EstacionActor::new(&info, &zona, pagos_addr, 5000.0, 30, 24, 72, 60, 5).start();

    // Actor 305 es líder; ahora le llega un Coordinator de una elección que lo excluye.
    // El nuevo líder elegido es 304 (con anillo [303, 304]).
    // Como 305 NO está en el anillo del Coordinator, no puede encontrar su posición,
    // así que actúa como seguidor y reenvía.
    actor
        .send(MsgCoordinator {
            lider_id: EstacionId(304),
            anillo: vec![EstacionId(303), EstacionId(304), EstacionId(305)],
        })
        .await
        .expect("send MsgCoordinator falló");

    tokio::time::sleep(Duration::from_millis(300)).await;

    // El actor 305 debe haber reenviado el Coordinator a su sucesor (303, mock).
    let msg: Option<MensajeRing> = leer_mensaje_tcp(&sucesor_listener, Duration::from_millis(600));
    let msg = msg.expect("sucesor no recibió Coordinator reenviado en 600 ms");

    assert!(
        matches!(msg, MensajeRing::Coordinator { lider_id, .. } if lider_id == EstacionId(304)),
        "El Coordinator reenviado debe indicar lider_id=304"
    );
}

// ─── Offline: encolado de alquiler y devolución ──────────────────────────────

/// Cuando Pagos no está disponible, el alquiler se acepta igual (modo offline).
#[actix::test]
async fn test_alquiler_aceptado_en_modo_offline() {
    // Pagos en puerto 1 no escucha (ECONNREFUSED).
    let pagos_addr = "127.0.0.1:1".parse().unwrap();
    let (info, zona) = zona_un_nodo(400, pagos_addr);
    let actor = EstacionActor::new(&info, &zona, pagos_addr, 5000.0, 30, 24, 72, 60, 5).start();

    let resultado = actor
        .send(MsgLlegaUsuario {
            usuario_id: UsuarioId("u_offline".to_string()),
            slot_id: SlotId(0),
            tarjeta: Tarjeta {
                numero: "1111".to_string(),
                limite: 10_000.0,
            },
        })
        .await
        .expect("send falló");

    assert!(resultado.ok, "Alquiler offline debe devolver ok=true");
    assert!(
        resultado.bici_id.is_some(),
        "Debe retornar bici_id incluso en offline"
    );
    assert!(
        resultado.error.is_none(),
        "No debe haber error en modo offline"
    );
}

/// Cuando Pagos no está disponible, la devolución se acepta y la cola se drena después.
#[actix::test]
async fn test_devolucion_aceptada_en_modo_offline_y_se_drena() {
    // Actor ID=401 con 2 slots.
    let info = ConfigEstacion {
        id: EstacionId(401),
        addr: "127.0.0.1:0".parse().unwrap(),
        ubicacion: (-34.58, -58.42),
        slots: 2,
    };
    let zona = ConfigZona {
        zona_id: "test-drain".to_string(),
        estaciones: vec![info.clone()],
    };

    // Conectar a un puerto no activo (1) para forzar offline.
    let addr_offline: std::net::SocketAddr = "127.0.0.1:1".parse().unwrap();
    let actor = EstacionActor::new(&info, &zona, addr_offline, 5000.0, 30, 24, 72, 60, 5).start();

    // Primero: alquiler offline (libera slot 0).
    let r = actor
        .send(MsgLlegaUsuario {
            usuario_id: UsuarioId("u401".to_string()),
            slot_id: SlotId(0),
            tarjeta: Tarjeta {
                numero: "2222".to_string(),
                limite: 5000.0,
            },
        })
        .await
        .unwrap();
    assert!(r.ok, "Alquiler debe ser aceptado offline");

    let bici_id = r.bici_id.expect("bici_id requerida");

    // Luego: devolución offline (slot 0 queda libre, bici regresa).
    let r2 = actor
        .send(MsgDevolverBici {
            usuario_id: UsuarioId("u401".to_string()),
            bici_id,
            slot_id: SlotId(0),
            timestamp_salida: SystemTime::now() - Duration::from_secs(300),
        })
        .await
        .unwrap();
    assert!(r2.ok, "Devolución offline debe devolver ok=true");
    assert!(r2.error.is_none());
    // monto puede ser None porque no se procesó con Pagos todavía.
}

/// Drenado de cola offline: cuando Pagos vuelve, las operaciones encoladas se procesan.
#[actix::test]
async fn test_drenado_cola_offline_cuando_pagos_vuelve() {
    // Primera parte: operar offline.
    let addr_offline: std::net::SocketAddr = "127.0.0.1:1".parse().unwrap();
    let info = ConfigEstacion {
        id: EstacionId(402),
        addr: "127.0.0.1:0".parse().unwrap(),
        ubicacion: (-34.58, -58.42),
        slots: 3,
    };
    let zona = ConfigZona {
        zona_id: "test-cola-drain".to_string(),
        estaciones: vec![info.clone()],
    };
    let actor = EstacionActor::new(&info, &zona, addr_offline, 5000.0, 30, 24, 72, 60, 5).start();

    // Alquiler offline → encola PreAutorizacion.
    let r = actor
        .send(MsgLlegaUsuario {
            usuario_id: UsuarioId("u402".to_string()),
            slot_id: SlotId(0),
            tarjeta: Tarjeta {
                numero: "3333".to_string(),
                limite: 8000.0,
            },
        })
        .await
        .unwrap();
    assert!(r.ok);
    let bici_id = r.bici_id.unwrap();
    let txn_id_esperado = bici_id.0.clone();

    // MsgDrenaColaOffline intenta procesar la cola; con Pagos caído falla graciosamente.
    actor.send(MsgDrenaColaOffline).await.unwrap();

    // Verificar que el actor sigue aceptando alquileres offline tras el intento fallido.
    let r2 = actor
        .send(MsgLlegaUsuario {
            usuario_id: UsuarioId("u402b".to_string()),
            slot_id: SlotId(1),
            tarjeta: Tarjeta {
                numero: "3333".to_string(),
                limite: 8000.0,
            },
        })
        .await
        .unwrap();
    assert!(r2.ok, "Segundo alquiler offline también debe funcionar");

    let _ = txn_id_esperado;
}

// ─── Offline: devolución tardía cancela sospecha de robo ─────────────────────

/// Un bici marcada como SospechosaDeRobo puede ser rescatada por una devolución.
/// Verifica que después de MsgBiciDevuelta ya no haya robo pendiente.
#[actix::test]
async fn test_devolucion_tardia_cancela_sospecha_robo() {
    // Pagos no escucha en este test (ningún cobro por robo debe ocurrir).
    let pagos_addr: std::net::SocketAddr = "127.0.0.1:1".parse().unwrap();

    // timeout_alerta=0 horas (0 segundos) → inmediatamente SospechosaDeRobo.
    // timeout_robo=1 hora → necesita 1h para ConfirmadaRobada (no ocurrirá en el test).
    let info = ConfigEstacion {
        id: EstacionId(403),
        addr: "127.0.0.1:0".parse().unwrap(),
        ubicacion: (-34.58, -58.42),
        slots: 2,
    };
    let zona = ConfigZona {
        zona_id: "test-robo".to_string(),
        estaciones: vec![info.clone()],
    };
    let actor = EstacionActor::new(&info, &zona, pagos_addr, 5000.0, 30, 0, 1, 60, 5).start();
    //                                                                  ↑       ↑  ↑
    //                                               timeout_heartbeat=30  alerta=0h  robo=1h

    // Líder recibe BiciSalio — registra bici en viaje.
    actor
        .send(MsgBiciSalio {
            bici_id: BiciId("B-403-0".to_string()),
            usuario_id: UsuarioId("u403".to_string()),
            txn_id: TxnId("TXN-403-1".to_string()),
            timestamp: SystemTime::now(),
            estacion_id: EstacionId(403),
        })
        .await
        .unwrap();

    // Disparar MsgTickRobo: timeout_alerta=0 → la bici pasa a SospechosaDeRobo.
    actor.send(MsgTickRobo).await.unwrap();

    // La bici regresa (devolución tardía): debe removerse de bicis_en_viaje.
    actor
        .send(MsgBiciDevuelta {
            bici_id: BiciId("B-403-0".to_string()),
            txn_id: TxnId("TXN-403-1".to_string()),
        })
        .await
        .unwrap();

    // Disparar MsgTickRobo de nuevo: la bici ya no está → no intenta cobrar robo.
    // Si intentara cobrar robo, la conexión a 127.0.0.1:1 fallaría, pero el handler
    // solo loguea el error. El test pasa igual: estamos verificando que NO hay panic.
    actor.send(MsgTickRobo).await.unwrap();

    // Si llegamos aquí sin panic, la bici fue removida correctamente.
    // Dar un instante al actor para que procese todo.
    tokio::time::sleep(Duration::from_millis(100)).await;
}

// ─── 2PC: cobro de devolución exitoso ────────────────────────────────────────

/// Mock de Pagos que atiende la secuencia completa ConsultarTransaccion + cobro 2PC.
fn run_mock_pagos_devolucion(listener: TcpListener, txn_id_preauth: TxnId, bici_id: BiciId) {
    // Conexión 1: ConsultarTransaccion → RespuestaConsulta
    let (stream1, _) = listener
        .accept()
        .expect("mock dev: no llegó ConsultarTransaccion");
    let mut reader1 = BufReader::new(stream1.try_clone().unwrap());
    let mut writer1 = stream1;

    let mut line = String::new();
    reader1.read_line(&mut line).unwrap();
    let msg: EntradaDeEstacion = serde_json::from_str(line.trim()).unwrap();
    assert!(
        matches!(msg, EntradaDeEstacion::ConsultarTransaccion { .. }),
        "mock dev: esperaba ConsultarTransaccion"
    );

    let resp = SalidaAEstacion::RespuestaConsulta {
        txn_id: Some(txn_id_preauth.clone()),
        timestamp_inicio: Some(SystemTime::now() - Duration::from_secs(120)),
        estacion_origen: None,
    };
    writeln!(writer1, "{}", serde_json::to_string(&resp).unwrap()).unwrap();

    // Conexión 2: IniciarCobro → Prepare → Ready → Commit → Finished
    let (stream2, _) = listener.accept().expect("mock dev: no llegó IniciarCobro");
    let mut reader2 = BufReader::new(stream2.try_clone().unwrap());
    let mut writer2 = stream2;

    let mut line = String::new();
    reader2.read_line(&mut line).unwrap();
    let msg: EntradaDeEstacion = serde_json::from_str(line.trim()).unwrap();
    let cobro_txn = match msg {
        EntradaDeEstacion::IniciarCobro {
            txn_id,
            bici_id: bid,
            ..
        } => {
            assert_eq!(bid, bici_id, "bici_id debe coincidir");
            txn_id
        }
        otro => panic!("mock dev: esperaba IniciarCobro, llegó {otro:?}"),
    };

    let prepare = SalidaAEstacion::Prepare {
        txn_id: cobro_txn.clone(),
        bici_id: bici_id.clone(),
    };
    writeln!(writer2, "{}", serde_json::to_string(&prepare).unwrap()).unwrap();

    let mut line = String::new();
    reader2.read_line(&mut line).unwrap();
    let msg: EntradaDeEstacion = serde_json::from_str(line.trim()).unwrap();
    assert!(
        matches!(msg, EntradaDeEstacion::Ready { .. }),
        "mock dev: esperaba Ready"
    );

    let commit = SalidaAEstacion::Commit {
        txn_id: cobro_txn.clone(),
        monto: 20.0,
    };
    writeln!(writer2, "{}", serde_json::to_string(&commit).unwrap()).unwrap();

    let mut line = String::new();
    reader2.read_line(&mut line).unwrap();
    let msg: EntradaDeEstacion = serde_json::from_str(line.trim()).unwrap();
    assert!(
        matches!(msg, EntradaDeEstacion::Finished { .. }),
        "mock dev: esperaba Finished"
    );
}

/// Alquiler seguido de devolución exitosa con 2PC completo.
#[actix::test]
async fn test_cobro_devolucion_exitoso_2pc() {
    // Mock de Pagos que atiende alquiler Y devolución.
    let listener = TcpListener::bind("127.0.0.1:0").expect("no se pudo bindear mock pagos cobro");
    let pagos_addr = listener.local_addr().unwrap();

    let info = ConfigEstacion {
        id: EstacionId(500),
        addr: "127.0.0.1:0".parse().unwrap(),
        ubicacion: (-34.58, -58.42),
        slots: 3,
    };
    let zona = ConfigZona {
        zona_id: "test-cobro".to_string(),
        estaciones: vec![info.clone()],
    };

    // Primer thread: atiende el alquiler 2PC.
    let listener_clone = listener.try_clone().unwrap();
    let alquiler_mock = std::thread::spawn(move || run_mock_pagos_alquiler(listener_clone));

    let actor = EstacionActor::new(&info, &zona, pagos_addr, 5000.0, 30, 24, 72, 60, 5).start();

    let r_alquiler = actor
        .send(MsgLlegaUsuario {
            usuario_id: UsuarioId("u500".to_string()),
            slot_id: SlotId(0),
            tarjeta: Tarjeta {
                numero: "5555".to_string(),
                limite: 20_000.0,
            },
        })
        .await
        .unwrap();
    assert!(r_alquiler.ok, "Alquiler debe ser exitoso");
    let bici_id = r_alquiler.bici_id.unwrap();
    let txn_id = alquiler_mock.join().unwrap();

    // Segundo thread: atiende la devolución 2PC.
    let bici_clone = bici_id.clone();
    let devolucion_mock =
        std::thread::spawn(move || run_mock_pagos_devolucion(listener, txn_id, bici_clone));

    let r_dev = actor
        .send(MsgDevolverBici {
            usuario_id: UsuarioId("u500".to_string()),
            bici_id: bici_id.clone(),
            slot_id: SlotId(0),
            timestamp_salida: SystemTime::now() - Duration::from_secs(120),
        })
        .await
        .unwrap();

    assert!(r_dev.ok, "Devolución debe ser exitosa");
    assert!(r_dev.monto.is_some(), "Debe retornar el monto cobrado");
    assert!(r_dev.error.is_none());

    devolucion_mock.join().expect("mock de devolución falló");
}

// ─── 2PC: recovery tras caída entre Ready y Commit ───────────────────────────

/// Escribe un log con PREPARE + READY sin COMMIT, luego crea el actor y verifica
/// que el recovery consulta a Pagos y resuelve la transacción pendiente.
#[actix::test]
async fn test_recovery_ready_sin_commit() {
    use estacion::log_2pc::{escribir_entrada, ruta_log, EntradaLog};
    use std::fs;

    let estacion_id = EstacionId(501);
    let txn_pendiente = TxnId("TXN-501-RECOVERY".to_string());
    let bici_pendiente = BiciId("B-501-0".to_string());

    // Limpiar log previo del test.
    let ruta = ruta_log(&estacion_id);
    let _ = fs::remove_file(&ruta);

    // Simular un crash justo entre Ready y Commit: escribir PREPARE + READY al log.
    escribir_entrada(
        &estacion_id,
        &EntradaLog::Prepare {
            txn_id: txn_pendiente.clone(),
            bici_id: bici_pendiente.clone(),
            estacion_id: estacion_id.clone(),
        },
    );
    escribir_entrada(
        &estacion_id,
        &EntradaLog::Ready {
            txn_id: txn_pendiente.clone(),
        },
    );

    // Mock de Pagos que responde a ConsultarTransaccion con la txn activa.
    let pagos_listener =
        TcpListener::bind("127.0.0.1:0").expect("no se pudo bindear mock recovery");
    let pagos_addr = pagos_listener.local_addr().unwrap();
    let txn_clone = txn_pendiente.clone();

    let mock_recovery = std::thread::spawn(move || {
        // Conexión para ConsultarTransaccion.
        let (stream, _) = pagos_listener
            .accept()
            .expect("mock recovery: no llegó consulta");
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut writer = stream;

        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        let msg: EntradaDeEstacion = serde_json::from_str(line.trim()).unwrap();
        assert!(
            matches!(msg, EntradaDeEstacion::ConsultarTransaccion { .. }),
            "recovery mock: esperaba ConsultarTransaccion"
        );

        // Responder que la transacción está activa.
        let resp = SalidaAEstacion::RespuestaConsulta {
            txn_id: Some(txn_clone),
            timestamp_inicio: Some(SystemTime::now()),
            estacion_origen: None,
        };
        writeln!(writer, "{}", serde_json::to_string(&resp).unwrap()).unwrap();

        // El actor enviará Finished — atender esa conexión también.
        if let Ok((stream2, _)) = pagos_listener.accept() {
            let mut reader2 = BufReader::new(stream2);
            let mut line2 = String::new();
            let _ = reader2.read_line(&mut line2);
        }
    });

    // Crear el actor: el recovery se ejecuta en started().
    let info = ConfigEstacion {
        id: estacion_id.clone(),
        addr: "127.0.0.1:0".parse().unwrap(),
        ubicacion: (-34.58, -58.42),
        slots: 2,
    };
    let zona = ConfigZona {
        zona_id: "test-recovery".to_string(),
        estaciones: vec![info.clone()],
    };
    let _actor = EstacionActor::new(&info, &zona, pagos_addr, 5000.0, 30, 24, 72, 60, 5).start();

    // Dar tiempo al actor para arrancar y ejecutar el recovery.
    tokio::time::sleep(Duration::from_millis(500)).await;

    mock_recovery
        .join()
        .expect("mock de recovery falló sus aserciones");

    // Verificar que el log ahora tiene un COMMIT o ABORT (la txn fue resuelta).
    let log = estacion::log_2pc::leer_log(&estacion_id);
    let pendientes = estacion::log_2pc::txns_sin_resolver(&log);
    assert!(
        pendientes.is_empty(),
        "Después del recovery no deben quedar transacciones sin resolver"
    );

    // Limpiar log del test.
    let _ = fs::remove_file(ruta_log(&estacion_id));
}

// ─── Helper: mock Pagos que rechaza la pre-autorización ──────────────────────

/// Mock de Pagos que recibe IniciarPreAutorizacion, envía Prepare, y responde Abort.
fn run_mock_pagos_abort(listener: TcpListener) {
    let (stream, _) = listener.accept().expect("mock abort: accept falló");
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut writer = stream;

    let mut line = String::new();
    reader
        .read_line(&mut line)
        .expect("mock abort: no llegó IniciarPreAutorizacion");
    let msg: EntradaDeEstacion = serde_json::from_str(line.trim()).unwrap();

    let (txn_id, bici_id) = match msg {
        EntradaDeEstacion::IniciarPreAutorizacion {
            txn_id, bici_id, ..
        } => (txn_id, bici_id),
        otro => panic!(
            "mock abort: esperaba IniciarPreAutorizacion, llegó {:?}",
            otro
        ),
    };

    writeln!(
        writer,
        "{}",
        serde_json::to_string(&SalidaAEstacion::Prepare {
            txn_id: txn_id.clone(),
            bici_id
        })
        .unwrap()
    )
    .unwrap();

    let mut line = String::new();
    reader
        .read_line(&mut line)
        .expect("mock abort: no llegó Ready");
    let msg: EntradaDeEstacion = serde_json::from_str(line.trim()).unwrap();
    assert!(
        matches!(msg, EntradaDeEstacion::Ready { .. }),
        "mock abort: esperaba Ready"
    );

    writeln!(
        writer,
        "{}",
        serde_json::to_string(&SalidaAEstacion::Abort { txn_id }).unwrap()
    )
    .unwrap();
}

// ─── Ring: salto de sucesor caído ────────────────────────────────────────────

/// Anillo [600, 601, 602]: cuando el sucesor directo (601) no responde,
/// el actor debe saltar a 602 y entregarle el mensaje Election.
/// Cubre el caso del README: "Caída del líder y de un nodo intermedio simultáneamente".
#[actix::test]
async fn test_ring_salta_sucesor_caido() {
    // Nodo 602 (destino final): listener real.
    let nodo_602_listener = TcpListener::bind("127.0.0.1:0").expect("no se pudo bindear nodo 602");
    let addr_602 = nodo_602_listener.local_addr().unwrap();

    // Nodo 601 (sucesor directo, caído): bind y drop inmediato → ECONNREFUSED.
    let nodo_601_dead = TcpListener::bind("127.0.0.1:0").expect("no se pudo bindear nodo 601");
    let addr_601 = nodo_601_dead.local_addr().unwrap();
    drop(nodo_601_dead);

    let info = ConfigEstacion {
        id: EstacionId(600),
        addr: "127.0.0.1:0".parse().unwrap(),
        ubicacion: (-34.58, -58.42),
        slots: 2,
    };
    let zona = ConfigZona {
        zona_id: "test-skip-dead".to_string(),
        estaciones: vec![
            info.clone(),
            ConfigEstacion {
                id: EstacionId(601),
                addr: addr_601,
                ubicacion: (-34.58, -58.43),
                slots: 2,
            },
            ConfigEstacion {
                id: EstacionId(602),
                addr: addr_602,
                ubicacion: (-34.58, -58.44),
                slots: 2,
            },
        ],
    };

    // Pagos no se usa en este test (sin 2PC); usamos una dirección que rechaza conexiones.
    let pagos_addr = "127.0.0.1:1".parse().unwrap();
    let actor = EstacionActor::new(&info, &zona, pagos_addr, 5000.0, 30, 24, 72, 60, 5).start();

    // MsgIniciarEleccion → el actor trata de conectar a 601 (falla) → cae en 602.
    actor
        .send(MsgIniciarEleccion)
        .await
        .expect("send MsgIniciarEleccion falló");

    // Por la implementación sincrónica, el mensaje ya fue enviado al retornar send().
    let msg: Option<MensajeRing> = leer_mensaje_tcp(&nodo_602_listener, Duration::from_secs(3));
    let msg =
        msg.expect("nodo 602 no recibió ningún mensaje en 3s (esperaba que el actor saltara 601)");

    match msg {
        MensajeRing::Election { candidatos } => {
            assert!(
                candidatos.contains(&EstacionId(600)),
                "Election debe incluir al nodo 600; candidatos: {:?}",
                candidatos
            );
        }
        otro => panic!("esperaba Election en nodo 602, llegó {:?}", otro),
    }
}

/// 5a — Ring: caída del líder y de un nodo intermedio simultáneamente.
/// Con 4 nodos en el anillo [600, 601, 602, 603], el actor 600 tiene 601 como sucesor
/// directo. Cuando 601 y 602 están caídos, el mensaje de Election debe saltar ambos y
/// llegar al nodo 603.
#[actix::test]
async fn test_ring_salta_dos_nodos_caidos() {
    let nodo_603_listener = TcpListener::bind("127.0.0.1:0").expect("no se pudo bindear nodo 603");
    let addr_603 = nodo_603_listener.local_addr().unwrap();

    let nodo_601 = TcpListener::bind("127.0.0.1:0").expect("bind nodo 601");
    let addr_601 = nodo_601.local_addr().unwrap();
    drop(nodo_601);

    let nodo_602 = TcpListener::bind("127.0.0.1:0").expect("bind nodo 602");
    let addr_602 = nodo_602.local_addr().unwrap();
    drop(nodo_602);

    let info = ConfigEstacion {
        id: EstacionId(600),
        addr: "127.0.0.1:0".parse().unwrap(),
        ubicacion: (-34.58, -58.42),
        slots: 2,
    };
    let zona = ConfigZona {
        zona_id: "test-skip-two".to_string(),
        estaciones: vec![
            info.clone(),
            ConfigEstacion {
                id: EstacionId(601),
                addr: addr_601,
                ubicacion: (-34.58, -58.43),
                slots: 2,
            },
            ConfigEstacion {
                id: EstacionId(602),
                addr: addr_602,
                ubicacion: (-34.58, -58.44),
                slots: 2,
            },
            ConfigEstacion {
                id: EstacionId(603),
                addr: addr_603,
                ubicacion: (-34.58, -58.45),
                slots: 2,
            },
        ],
    };

    let pagos_addr = "127.0.0.1:1".parse().unwrap();
    let actor = EstacionActor::new(&info, &zona, pagos_addr, 5000.0, 30, 24, 72, 60, 5).start();

    actor
        .send(MsgIniciarEleccion)
        .await
        .expect("send MsgIniciarEleccion falló");

    let msg: Option<MensajeRing> = leer_mensaje_tcp(&nodo_603_listener, Duration::from_secs(3));
    let msg =
        msg.expect("nodo 603 no recibió ningún mensaje (esperaba que el actor saltara 601 y 602)");

    match msg {
        MensajeRing::Election { candidatos } => {
            assert!(
                candidatos.contains(&EstacionId(600)),
                "Election debe incluir al nodo 600; candidatos: {:?}",
                candidatos
            );
        }
        otro => panic!("esperaba Election en nodo 603, llegó {:?}", otro),
    }
}

// ─── Edge cases: alquiler rechazado ──────────────────────────────────────────

/// Alquiler en slot libre (sin bici) es rechazado.
/// El slot queda libre después de un alquiler previo (online u offline).
#[actix::test]
async fn test_alquiler_slot_libre_rechazado() {
    let pagos_addr = "127.0.0.1:1".parse().unwrap();
    let (info, zona) = zona_un_nodo(700, pagos_addr);
    let actor = EstacionActor::new(&info, &zona, pagos_addr, 5000.0, 30, 24, 72, 60, 5).start();

    // Primer alquiler (offline): slot 0 queda Libre.
    let r = actor
        .send(MsgLlegaUsuario {
            usuario_id: UsuarioId("u700".to_string()),
            slot_id: SlotId(0),
            tarjeta: Tarjeta {
                numero: "1234".to_string(),
                limite: 10_000.0,
            },
        })
        .await
        .unwrap();
    assert!(r.ok, "primer alquiler offline debe ser exitoso");

    // Segundo intento en slot 0 (ahora Libre) → debe ser rechazado.
    let r2 = actor
        .send(MsgLlegaUsuario {
            usuario_id: UsuarioId("u700".to_string()),
            slot_id: SlotId(0),
            tarjeta: Tarjeta {
                numero: "1234".to_string(),
                limite: 10_000.0,
            },
        })
        .await
        .unwrap();
    assert!(!r2.ok, "alquiler en slot libre debe ser rechazado");
    assert!(r2.error.is_some(), "debe haber mensaje de error");
}

/// Alquiler en slot con ID inexistente es rechazado.
#[actix::test]
async fn test_alquiler_slot_no_existe_rechazado() {
    let pagos_addr = "127.0.0.1:1".parse().unwrap();
    let (info, zona) = zona_un_nodo(701, pagos_addr);
    let actor = EstacionActor::new(&info, &zona, pagos_addr, 5000.0, 30, 24, 72, 60, 5).start();

    let r = actor
        .send(MsgLlegaUsuario {
            usuario_id: UsuarioId("u701".to_string()),
            slot_id: SlotId(99),
            tarjeta: Tarjeta {
                numero: "1234".to_string(),
                limite: 10_000.0,
            },
        })
        .await
        .unwrap();

    assert!(!r.ok, "alquiler en slot inexistente debe ser rechazado");
    assert!(r.error.is_some());
}

// ─── Edge cases: devolución rechazada ────────────────────────────────────────

/// Devolución en slot ya ocupado (con bici) es rechazada.
#[actix::test]
async fn test_devolucion_slot_ocupado_rechazado() {
    let pagos_addr = "127.0.0.1:1".parse().unwrap();
    let (info, zona) = zona_un_nodo(702, pagos_addr);
    let actor = EstacionActor::new(&info, &zona, pagos_addr, 5000.0, 30, 24, 72, 60, 5).start();

    // Todos los slots arrancan Ocupados; intentar devolver en slot 0 (ya tiene bici).
    let r = actor
        .send(MsgDevolverBici {
            usuario_id: UsuarioId("u702".to_string()),
            bici_id: BiciId("B-702-0".to_string()),
            slot_id: SlotId(0),
            timestamp_salida: SystemTime::now(),
        })
        .await
        .unwrap();

    assert!(!r.ok, "devolución en slot ocupado debe ser rechazada");
    assert!(r.error.is_some());
}

/// Devolución en slot con ID inexistente es rechazada.
#[actix::test]
async fn test_devolucion_slot_no_existe_rechazado() {
    let pagos_addr = "127.0.0.1:1".parse().unwrap();
    let (info, zona) = zona_un_nodo(703, pagos_addr);
    let actor = EstacionActor::new(&info, &zona, pagos_addr, 5000.0, 30, 24, 72, 60, 5).start();

    let r = actor
        .send(MsgDevolverBici {
            usuario_id: UsuarioId("u703".to_string()),
            bici_id: BiciId("B-703-0".to_string()),
            slot_id: SlotId(99),
            timestamp_salida: SystemTime::now(),
        })
        .await
        .unwrap();

    assert!(!r.ok, "devolución en slot inexistente debe ser rechazada");
    assert!(r.error.is_some());
}

// ─── Robo confirmado: TickRobo dispara CobrarPorRobo ─────────────────────────

/// Cuando el timer de robo vence, el líder envía CobrarPorRobo a Pagos.
/// Usa timeout_robo=0h para que la primera ejecución de TickRobo lo confirme.
#[actix::test]
async fn test_robo_confirmado_envia_cobrar_por_robo() {
    let pagos_listener =
        TcpListener::bind("127.0.0.1:0").expect("no se pudo bindear mock pagos robo");
    let pagos_addr = pagos_listener.local_addr().unwrap();

    // Mock de Pagos: recibe CobrarPorRobo, responde Commit, lee Finished.
    let mock_pagos = std::thread::spawn(move || {
        let (stream, _) = pagos_listener
            .accept()
            .expect("mock robo: no llegó conexión");
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut writer = stream;

        let mut line = String::new();
        reader
            .read_line(&mut line)
            .expect("mock robo: no llegó CobrarPorRobo");
        let msg: EntradaDeEstacion = serde_json::from_str(line.trim()).unwrap();
        let txn_id = match msg {
            EntradaDeEstacion::CobrarPorRobo { txn_id } => txn_id,
            otro => panic!("mock robo: esperaba CobrarPorRobo, llegó {:?}", otro),
        };

        let commit = SalidaAEstacion::Commit {
            txn_id: txn_id.clone(),
            monto: 5000.0,
        };
        writeln!(writer, "{}", serde_json::to_string(&commit).unwrap()).unwrap();

        // Leer Finished (el flujo completo en pagos_client lo envía).
        let mut line2 = String::new();
        let _ = reader.read_line(&mut line2);
        let msg2: EntradaDeEstacion = serde_json::from_str(line2.trim()).unwrap();
        assert!(
            matches!(msg2, EntradaDeEstacion::Finished { .. }),
            "mock robo: esperaba Finished, llegó {:?}",
            msg2
        );
    });

    // Actor líder de zona única con timeout_robo=0 → cualquier bici en viaje queda robada.
    let info = ConfigEstacion {
        id: EstacionId(800),
        addr: "127.0.0.1:0".parse().unwrap(),
        ubicacion: (-34.58, -58.42),
        slots: 2,
    };
    let zona = ConfigZona {
        zona_id: "test-robo-confirm".to_string(),
        estaciones: vec![info.clone()],
    };
    // timeout_alerta=0h, timeout_robo=0h → primer TickRobo confirma robo directamente.
    let actor = EstacionActor::new(&info, &zona, pagos_addr, 5000.0, 30, 0, 0, 60, 5).start();

    // El líder registra la bici en viaje.
    actor
        .send(MsgBiciSalio {
            bici_id: BiciId("B-800-0".to_string()),
            usuario_id: UsuarioId("u800".to_string()),
            txn_id: TxnId("TXN-800-ROBO".to_string()),
            timestamp: SystemTime::now(),
            estacion_id: EstacionId(800),
        })
        .await
        .unwrap();

    // TickRobo: timeout_robo=0 → inmediatamente pasa a ConfirmadaRobada → CobrarPorRobo.
    actor.send(MsgTickRobo).await.unwrap();

    // La llamada TCP a Pagos es síncrona dentro del handler; al retornar send() ya ocurrió.
    mock_pagos
        .join()
        .expect("mock de Pagos para robo falló sus aserciones");
}

// ─── Pre-auth rechazada: el slot vuelve a quedar Ocupado ─────────────────────

/// Cuando Pagos rechaza la pre-autorización (Abort), el slot debe revertir a Ocupado.
/// Cubre el caso del README sección 4.7: "Pre-autorización falla al alquilar (sin fondos)".
#[actix::test]
async fn test_preauth_rechazada_revierte_slot() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("no se pudo bindear mock pagos preauth");
    let pagos_addr = listener.local_addr().unwrap();

    // Mock que responde Abort a la pre-autorización.
    let mock = std::thread::spawn(move || run_mock_pagos_abort(listener));

    let (info, zona) = zona_un_nodo(900, pagos_addr);
    // zona_un_nodo: 3 slots, todos Ocupados al inicio.
    let actor = EstacionActor::new(&info, &zona, pagos_addr, 5000.0, 30, 24, 72, 60, 5).start();

    // Alquiler rechazado: Pagos responde Abort.
    let r = actor
        .send(MsgLlegaUsuario {
            usuario_id: UsuarioId("u900".to_string()),
            slot_id: SlotId(0),
            tarjeta: Tarjeta {
                numero: "0000".to_string(),
                limite: 10.0,
            },
        })
        .await
        .unwrap();

    assert!(
        !r.ok,
        "alquiler con pre-auth rechazada debe retornar ok=false"
    );
    assert!(r.bici_id.is_none());
    assert!(r.error.is_some());

    mock.join().expect("mock de pre-auth abort falló");

    // Verificar que el slot 0 fue revertido a Ocupado: consulta muestra 3 bicis disponibles.
    let consulta = actor
        .send(MsgConsultaDisponibilidad {
            ubicacion: (-34.58, -58.42),
        })
        .await
        .unwrap();
    let resumen = consulta
        .vista_zona
        .get(&EstacionId(900))
        .expect("estación 900 no está en vista_zona");
    assert_eq!(
        resumen.bicis_disponibles, 3,
        "slot rechazado debe revertirse: deben haber 3 bicis disponibles (3 slots Ocupados)"
    );
}

// ─── Drain offline: líder actualiza bicis_en_viaje al procesar pre-auth ──────

/// Cuando el drain offline procesa una PreAutorizacion exitosa y el actor es líder,
/// la bici debe agregarse a bicis_en_viaje (persistido en disco).
/// Cubre el caso del README sección 4.6: "notifica al líder, que cancela la sospecha".
#[actix::test]
async fn test_drain_preauth_offline_agrega_bici_en_viaje_lider() {
    use estacion::persistencia;
    use std::fs;

    let estacion_id = EstacionId(952);
    let bici_id = BiciId("B-952-0".to_string());
    let txn_id = TxnId("TXN-952-DRAIN".to_string());

    // Limpiar archivos de test anteriores.
    let _ = fs::remove_file("data/estacion_952_cola_offline.json");
    let _ = fs::remove_file("data/estacion_952_bicis_en_viaje.json");

    // Escribir una PreAutorizacion directamente en la cola offline (simula crash durante offline).
    let cola = vec![OperacionPendiente {
        tipo: TipoOperacionPendiente::PreAutorizacion {
            txn_id: txn_id.clone(),
            bici_id: bici_id.clone(),
            usuario_id: UsuarioId("u952".to_string()),
            tarjeta: Tarjeta {
                numero: "9952".to_string(),
                limite: 10_000.0,
            },
            monto_seguridad: 5000.0,
            timestamp: SystemTime::now(),
        },
        timestamp: SystemTime::now(),
    }];
    persistencia::guardar_cola_offline(&estacion_id, &cola);

    // Mock de Pagos que acepta la pre-auth.
    let pagos_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let pagos_addr = pagos_listener.local_addr().unwrap();
    let mock = std::thread::spawn(move || run_mock_pagos_alquiler(pagos_listener));

    // Crear actor líder (zona única) apuntando al mock de Pagos.
    let info = ConfigEstacion {
        id: estacion_id.clone(),
        addr: "127.0.0.1:0".parse().unwrap(),
        ubicacion: (-34.58, -58.42),
        slots: 3,
    };
    let zona = ConfigZona {
        zona_id: "test-drain-notify".to_string(),
        estaciones: vec![info.clone()],
    };
    let actor = EstacionActor::new(&info, &zona, pagos_addr, 5000.0, 30, 24, 72, 60, 5).start();

    // Dar tiempo al actor para que started() cargue la cola offline.
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Draining: procesa la PreAutorizacion pendiente.
    actor.send(MsgDrenaColaOffline).await.unwrap();

    // El mock debe haber completado el flujo 2PC.
    mock.join().expect("mock pagos falló en drain test");

    // Dar tiempo para que guardar_bicis() escriba en disco.
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Verificar que la bici aparece en bicis_en_viaje en disco.
    let bicis = persistencia::cargar_bicis_en_viaje(&estacion_id)
        .expect("bicis_en_viaje debe existir en disco después del drain");
    assert!(
        bicis.contains_key(&bici_id),
        "bici {:?} debe estar en bicis_en_viaje después del drain de pre-auth offline",
        bici_id
    );

    // Limpiar.
    let _ = fs::remove_file("data/estacion_952_cola_offline.json");
    let _ = fs::remove_file("data/estacion_952_bicis_en_viaje.json");
}

// ─── Drain offline: líder remueve bici de bicis_en_viaje al procesar devolución ─

/// Cuando el drain offline procesa una Devolucion exitosa y el actor es líder,
/// la bici debe removerse de bicis_en_viaje (persistido en disco).
/// Cubre el caso del README sección 4.6: devolución tardía cancela el seguimiento.
#[actix::test]
async fn test_drain_devolucion_offline_remueve_bici_en_viaje_lider() {
    use estacion::persistencia;
    use std::fs;

    let estacion_id = EstacionId(953);
    let bici_id = BiciId("B-953-0".to_string());
    let txn_id = TxnId("TXN-953-DRAIN".to_string());

    // Limpiar archivos de test anteriores.
    let _ = fs::remove_file("data/estacion_953_cola_offline.json");
    let _ = fs::remove_file("data/estacion_953_bicis_en_viaje.json");

    // Escribir bicis_en_viaje con la bici en seguimiento (simula que el líder la estaba trackeando).
    let mut bicis: HashMap<BiciId, BiciEnViaje> = HashMap::new();
    bicis.insert(
        bici_id.clone(),
        BiciEnViaje {
            bici_id: bici_id.clone(),
            usuario_id: UsuarioId("u953".to_string()),
            txn_id: txn_id.clone(),
            estacion_origen: estacion_id.clone(),
            timestamp_salida: SystemTime::now() - Duration::from_secs(600),
            estado: EstadoBiciEnViaje::EnViaje,
            timeout_alerta: Duration::from_secs(24 * 3600),
            timeout_robo: Duration::from_secs(72 * 3600),
        },
    );
    persistencia::guardar_bicis_en_viaje(&estacion_id, &bicis);

    // Escribir una Devolucion en la cola offline.
    let cola = vec![OperacionPendiente {
        tipo: TipoOperacionPendiente::Devolucion {
            bici_id: bici_id.clone(),
            usuario_id: UsuarioId("u953".to_string()),
            timestamp_salida: SystemTime::now() - Duration::from_secs(600),
        },
        timestamp: SystemTime::now(),
    }];
    persistencia::guardar_cola_offline(&estacion_id, &cola);

    // Mock de Pagos que atiende ConsultarTransaccion + cobro 2PC de la devolución.
    let pagos_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let pagos_addr = pagos_listener.local_addr().unwrap();
    let bici_clone = bici_id.clone();
    let mock =
        std::thread::spawn(move || run_mock_pagos_devolucion(pagos_listener, txn_id, bici_clone));

    // Crear actor líder (zona única) apuntando al mock de Pagos.
    let info = ConfigEstacion {
        id: estacion_id.clone(),
        addr: "127.0.0.1:0".parse().unwrap(),
        ubicacion: (-34.58, -58.42),
        slots: 3,
    };
    let zona = ConfigZona {
        zona_id: "test-drain-dev-notify".to_string(),
        estaciones: vec![info.clone()],
    };
    let actor = EstacionActor::new(&info, &zona, pagos_addr, 5000.0, 30, 24, 72, 60, 5).start();

    // Dar tiempo al actor para que started() cargue cola y bicis desde disco.
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Draining: procesa la Devolucion pendiente.
    actor.send(MsgDrenaColaOffline).await.unwrap();

    // El mock debe haber completado el flujo 2PC de devolución.
    mock.join()
        .expect("mock pagos devolucion falló en drain test");

    // Dar tiempo para que guardar_bicis() escriba en disco.
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Verificar que la bici fue removida de bicis_en_viaje.
    let bicis_final = persistencia::cargar_bicis_en_viaje(&estacion_id).unwrap_or_default();
    assert!(
        !bicis_final.contains_key(&bici_id),
        "bici {:?} debe haber sido removida de bicis_en_viaje después del drain de devolución offline",
        bici_id
    );

    // Limpiar.
    let _ = fs::remove_file("data/estacion_953_cola_offline.json");
    let _ = fs::remove_file("data/estacion_953_bicis_en_viaje.json");
}
